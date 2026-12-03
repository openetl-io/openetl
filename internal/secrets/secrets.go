// Package secrets seals secrets' values for the metadata store. Each org has
// data keys, which seal its values with AES-256-GCM: its active key seals new
// values, and each value names the key that sealed it. The install's
// key-encryption key, a local key or a KMS key, wraps the data keys.
package secrets

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	gsecrets "gocloud.dev/secrets"

	// The KMS drivers for --secrets-key's URLs.
	"gocloud.dev/secrets/awskms"
	"gocloud.dev/secrets/azurekeyvault"
	"gocloud.dev/secrets/gcpkms"
	"gocloud.dev/secrets/localsecrets"

	"github.com/openetl-io/openetl/internal/store/db"
)

// Keys stores each org's wrapped data keys; store.Store implements it.
type Keys interface {
	GetActiveOrgKey(ctx context.Context, orgID uuid.UUID) (db.OrgKey, error)
	GetOrgKey(ctx context.Context, arg db.GetOrgKeyParams) (db.OrgKey, error)
	ListOrgKeys(ctx context.Context, orgID uuid.UUID) ([]db.OrgKey, error)
	InsertOrgKey(ctx context.Context, arg db.InsertOrgKeyParams) error
}

// algorithm is what data keys seal with, as org_keys names it.
const algorithm = "AES-256-GCM"

type keyRef struct {
	org uuid.UUID
	id  uint32
}

type Keyring struct {
	kek *gsecrets.Keeper
	// What org_keys calls kek.
	kekID string
	keys  Keys

	mu   sync.Mutex
	deks map[keyRef]cipher.AEAD
	// Each org's active key, once read.
	active map[uuid.UUID]uint32
}

// Open opens the key-encryption key ref names, and checks that it unwraps
// each of the orgs' data keys. ref is a file holding a base64-encoded 32-byte
// key, or a base64key://, awskms://, gcpkms:// or azurekeyvault:// URL. A key
// file that doesn't exist is created, unless an org has a data key already.
func Open(ctx context.Context, ref string, keys Keys, orgs []uuid.UUID) (*Keyring, error) {
	var wrapped []db.OrgKey
	for _, org := range orgs {
		ks, err := keys.ListOrgKeys(ctx, org)
		if err != nil {
			return nil, err
		}
		wrapped = append(wrapped, ks...)
	}
	kek, id, err := openKEK(ctx, ref, len(wrapped) == 0)
	if err != nil {
		return nil, err
	}
	k := New(kek, id, keys)
	for _, w := range wrapped {
		if _, err := k.unwrap(ctx, w); err != nil {
			_ = kek.Close()
			return nil, err
		}
	}
	return k, nil
}

// New is a Keyring with the key-encryption key kek, which org_keys calls
// kekID.
func New(kek *gsecrets.Keeper, kekID string, keys Keys) *Keyring {
	return &Keyring{kek: kek, kekID: kekID, keys: keys, deks: map[keyRef]cipher.AEAD{}, active: map[uuid.UUID]uint32{}}
}

func (k *Keyring) Close() error { return k.kek.Close() }

// A sealed value is
//
//	[sealVersion][key ID: 4 bytes, big-endian][nonce: 12 bytes][ciphertext and tag]
//
// sealed with the org's data key of that ID and the caller's additional
// data. The header isn't in the additional data: the key ID only picks the
// key, so a value whose ID was changed is opened with another key and fails
// its tag, and the version picks the layout. Version 1 was the layout
// without a key ID, so a value's first byte tells the two apart.
const (
	sealVersion = 2
	headerSize  = 1 + 4
	nonceSize   = 12
)

var (
	// ErrVersion is the error for a value sealed in a layout this openetld
	// doesn't open.
	ErrVersion = errors.New("secrets: the value is sealed in a layout this openetld doesn't open")
	// ErrNoKey is the error for a value that names a data key its org doesn't
	// have.
	ErrNoKey = errors.New("secrets: the value names a data key its org doesn't have")
)

// AAD binds a secret's sealed value to the secret, so a value copied to
// another row doesn't open.
func AAD(org, workspace, id uuid.UUID) []byte {
	return []byte("openetl.secret.v1/" + org.String() + "/" + workspace.String() + "/" + id.String())
}

// Seal encrypts value with org's active data key, creating the key if org
// has none. aad binds the result to its place: Open needs the same aad.
func (k *Keyring) Seal(ctx context.Context, org uuid.UUID, aad, value []byte) ([]byte, error) {
	id, a, err := k.activeKey(ctx, org)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, nonceSize)
	_, _ = rand.Read(nonce)
	out := make([]byte, 0, headerSize+nonceSize+len(value)+a.Overhead())
	out = binary.BigEndian.AppendUint32(append(out, sealVersion), id)
	out = append(out, nonce...)
	return a.Seal(out, nonce, value, aad), nil
}

// Warm loads org's active data key, creating it if org has none, so that
// Seal then uses neither the database nor the key-encryption key. Callers
// that seal inside a transaction call it first.
func (k *Keyring) Warm(ctx context.Context, org uuid.UUID) error {
	_, _, err := k.activeKey(ctx, org)
	return err
}

// Open opens a value that Seal sealed for org with aad, with whichever of
// org's data keys sealed it.
func (k *Keyring) Open(ctx context.Context, org uuid.UUID, aad, sealed []byte) ([]byte, error) {
	if len(sealed) == 0 || sealed[0] == 0 {
		return nil, errors.New("secrets: not a sealed value")
	}
	switch v := sealed[0]; {
	case v < sealVersion:
		return nil, fmt.Errorf("%w: version %d is an older openetld's; set the secret again", ErrVersion, v)
	case v > sealVersion:
		return nil, fmt.Errorf("%w: version %d is a newer openetld's; upgrade openetld", ErrVersion, v)
	}
	n := headerSize + nonceSize
	if len(sealed) < n {
		return nil, errors.New("secrets: not a sealed value")
	}
	a, err := k.dataKey(ctx, org, binary.BigEndian.Uint32(sealed[1:headerSize]))
	if err != nil {
		return nil, err
	}
	v, err := a.Open(nil, sealed[headerSize:n], sealed[n:], aad)
	if err != nil {
		return nil, fmt.Errorf("secrets: can't open a value of org %s: %w", org, err)
	}
	return v, nil
}

func (k *Keyring) activeKey(ctx context.Context, org uuid.UUID) (uint32, cipher.AEAD, error) {
	k.mu.Lock()
	id, ok := k.active[org]
	a := k.deks[keyRef{org, id}]
	k.mu.Unlock()
	if ok {
		return id, a, nil
	}
	row, err := k.keys.GetActiveOrgKey(ctx, org)
	if errors.Is(err, pgx.ErrNoRows) {
		if err := k.addKey(ctx, org); err != nil {
			return 0, nil, err
		}
		// Another server may have stored its key first.
		row, err = k.keys.GetActiveOrgKey(ctx, org)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil, fmt.Errorf("secrets: org %s has no active data key", org)
	}
	if err != nil {
		return 0, nil, err
	}
	if a, err = k.unwrap(ctx, row); err != nil {
		return 0, nil, err
	}
	id, err = keyID(row)
	return id, a, err
}

// addKey gives org a new active data key, unless it has an active key.
func (k *Keyring) addKey(ctx context.Context, org uuid.UUID) error {
	dek := make([]byte, 32)
	_, _ = rand.Read(dek)
	w, err := k.kek.Encrypt(ctx, dek)
	if err != nil {
		return fmt.Errorf("secrets: wrap a data key: %w", err)
	}
	return k.keys.InsertOrgKey(ctx, db.InsertOrgKeyParams{OrgID: org, WrappedKey: w, Kek: k.kekID, Algorithm: algorithm})
}

func (k *Keyring) dataKey(ctx context.Context, org uuid.UUID, id uint32) (cipher.AEAD, error) {
	k.mu.Lock()
	a, ok := k.deks[keyRef{org, id}]
	k.mu.Unlock()
	if ok {
		return a, nil
	}
	if id == 0 || id > math.MaxInt32 {
		return nil, fmt.Errorf("%w: org %s, key %d", ErrNoKey, org, id)
	}
	row, err := k.keys.GetOrgKey(ctx, db.GetOrgKeyParams{OrgID: org, KeyID: int32(id)})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: org %s, key %d", ErrNoKey, org, id)
	}
	if err != nil {
		return nil, err
	}
	return k.unwrap(ctx, row)
}

// keyID is row's key ID as sealed values hold it.
func keyID(row db.OrgKey) (uint32, error) {
	if row.KeyID <= 0 {
		return 0, fmt.Errorf("secrets: org %s's data key has the ID %d", row.OrgID, row.KeyID)
	}
	return uint32(row.KeyID), nil
}

func (k *Keyring) unwrap(ctx context.Context, row db.OrgKey) (cipher.AEAD, error) {
	id, err := keyID(row)
	if err != nil {
		return nil, err
	}
	if row.Algorithm != algorithm {
		return nil, fmt.Errorf("secrets: org %s's data key %d seals with %s, which this openetld doesn't know; upgrade openetld", row.OrgID, id, row.Algorithm)
	}
	dek, err := k.kek.Decrypt(ctx, row.WrappedKey)
	if err != nil {
		var which string
		if row.Kek != "" && row.Kek != k.kekID {
			which = fmt.Sprintf(" (%s wrapped it, and --secrets-key is %s)", row.Kek, k.kekID)
		}
		return nil, fmt.Errorf("secrets: the key-encryption key can't unwrap org %s's data key %d%s; is --secrets-key the key its secrets were sealed with? %w", row.OrgID, id, which, err)
	}
	b, err := aes.NewCipher(dek)
	if err != nil {
		return nil, fmt.Errorf("secrets: org %s's data key %d: %w", row.OrgID, id, err)
	}
	a, err := cipher.NewGCM(b)
	if err != nil {
		return nil, err
	}
	k.mu.Lock()
	k.deks[keyRef{row.OrgID, id}] = a
	if row.Active {
		k.active[row.OrgID] = id
	}
	k.mu.Unlock()
	return a, nil
}

// openKEK opens the key-encryption key ref names, and gives what org_keys
// calls it: local: and a fingerprint for a local key, or a KMS key's URL
// without its options but region.
func openKEK(ctx context.Context, ref string, create bool) (*gsecrets.Keeper, string, error) {
	if s, rest, ok := strings.Cut(ref, "://"); ok {
		scheme := driver(s)
		// Don't quote ref in errors: a base64key:// URL is the key.
		if scheme == localsecrets.Scheme && rest == "" {
			return nil, "", errors.New("secrets: base64key:// needs a key; without one it makes a new key each start")
		}
		k, err := gsecrets.OpenKeeper(ctx, ref)
		if err != nil {
			return nil, "", fmt.Errorf("secrets: open the %s:// key: %w", scheme, err)
		}
		id, err := urlID(scheme, ref)
		if err != nil {
			_ = k.Close()
			return nil, "", err
		}
		return k, id, nil
	}
	b, err := os.ReadFile(filepath.Clean(ref))
	if errors.Is(err, fs.ErrNotExist) {
		if !create {
			return nil, "", fmt.Errorf("secrets: the key file %s doesn't exist, but secrets were sealed with a key; restore it, or point --secrets-key at that key", ref)
		}
		b, err = createKeyFile(ref)
	}
	if err != nil {
		return nil, "", fmt.Errorf("secrets: %w", err)
	}
	key, err := localsecrets.Base64KeyStd(strings.TrimSpace(string(b)))
	if err != nil {
		return nil, "", fmt.Errorf("secrets: the key file %s doesn't hold a base64-encoded 32-byte key", ref)
	}
	return localsecrets.NewKeeper(key), localID(key), nil
}

// localID names a local key by a fingerprint that tells nothing of it: the
// first 8 bytes of an HMAC-SHA256 under it, in hex.
func localID(key [32]byte) string {
	m := hmac.New(sha256.New, key[:])
	m.Write([]byte("openetl.kek.id"))
	return "local:" + hex.EncodeToString(m.Sum(nil)[:8])
}

// driver is the driver a key URL's scheme picks, as gocloud.dev/secrets
// picks it: in any case, and with or without a secrets+ or secrets+keeper+
// prefix.
func driver(scheme string) string {
	scheme = strings.ToLower(scheme)
	for _, p := range []string{"secrets+keeper+", "secrets+"} {
		scheme = strings.TrimPrefix(scheme, p)
	}
	return scheme
}

// urlID is what org_keys calls the key that ref, a URL whose scheme picks
// the driver scheme, names.
func urlID(scheme, ref string) (string, error) {
	u, err := url.Parse(ref)
	if err != nil {
		return "", fmt.Errorf("secrets: the %s:// key's URL doesn't parse", scheme)
	}
	switch scheme {
	case localsecrets.Scheme:
		key, err := localsecrets.Base64Key(u.Host)
		if err != nil {
			return "", fmt.Errorf("secrets: the %s:// key: %w", scheme, err)
		}
		return localID(key), nil
	case awskms.Scheme, gcpkms.Scheme, azurekeyvault.Scheme:
		return kmsID(scheme, u), nil
	}
	return "", fmt.Errorf("secrets: %s:// keys aren't supported", scheme)
}

// kmsID names a KMS key by its URL without the options that don't pick the
// key: all but region, which an AWS key ID or alias depends on.
func kmsID(scheme string, u *url.URL) string {
	id := scheme + "://" + u.Host + u.Path
	if r := u.Query().Get("region"); r != "" {
		id += "?region=" + url.QueryEscape(r)
	}
	return id
}

func createKeyFile(path string) ([]byte, error) {
	path = filepath.Clean(path)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	b := []byte(base64.StdEncoding.EncodeToString(key) + "\n")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, fs.ErrExist) {
		return os.ReadFile(path)
	}
	if err != nil {
		return nil, err
	}
	if _, err := f.Write(b); err != nil {
		_ = f.Close()
		return nil, err
	}
	return b, f.Close()
}
