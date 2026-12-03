package secrets

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/openetl-io/openetl/internal/store/db"
)

// memKeys is Keys in memory, with the store's key IDs and ON CONFLICT DO
// NOTHING.
type memKeys struct {
	mu   sync.Mutex
	keys map[uuid.UUID][]db.OrgKey
	// How many times GetActiveOrgKey was called.
	activeReads int
}

func (m *memKeys) GetActiveOrgKey(_ context.Context, org uuid.UUID) (db.OrgKey, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.activeReads++
	for _, k := range m.keys[org] {
		if k.Active {
			return k, nil
		}
	}
	return db.OrgKey{}, pgx.ErrNoRows
}

func (m *memKeys) GetOrgKey(_ context.Context, arg db.GetOrgKeyParams) (db.OrgKey, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range m.keys[arg.OrgID] {
		if k.KeyID == arg.KeyID {
			return k, nil
		}
	}
	return db.OrgKey{}, pgx.ErrNoRows
}

func (m *memKeys) ListOrgKeys(_ context.Context, org uuid.UUID) ([]db.OrgKey, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]db.OrgKey(nil), m.keys[org]...), nil
}

func (m *memKeys) InsertOrgKey(_ context.Context, arg db.InsertOrgKeyParams) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.keys == nil {
		m.keys = map[uuid.UUID][]db.OrgKey{}
	}
	var next int32 = 1
	for _, k := range m.keys[arg.OrgID] {
		if k.Active {
			return nil
		}
		next = max(next, k.KeyID+1)
	}
	m.keys[arg.OrgID] = append(m.keys[arg.OrgID], db.OrgKey{OrgID: arg.OrgID, KeyID: next, WrappedKey: arg.WrappedKey, Active: true, Kek: arg.Kek, Algorithm: arg.Algorithm})
	return nil
}

// retire makes org's active key inactive, as a rotation would.
func (m *memKeys) retire(org uuid.UUID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.keys[org] {
		m.keys[org][i].Active = false
	}
}

func (m *memKeys) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, ks := range m.keys {
		n += len(ks)
	}
	return n
}

func TestSealAndOpen(t *testing.T) {
	ctx := t.Context()
	keys := &memKeys{}
	k, err := Open(ctx, filepath.Join(t.TempDir(), "key"), keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = k.Close() }()
	org, other := uuid.New(), uuid.New()
	sealed, err := k.Seal(ctx, org, []byte("a"), []byte("hunter2"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(sealed, []byte("hunter2")) {
		t.Fatal("the sealed value holds the plaintext")
	}
	if want := []byte{2, 0, 0, 0, 1}; !bytes.HasPrefix(sealed, want) || len(sealed) != 5+12+len("hunter2")+16 {
		t.Fatalf("sealed % x, want version 2, key 1, a nonce and the ciphertext", sealed)
	}
	v, err := k.Open(ctx, org, []byte("a"), sealed)
	if err != nil || string(v) != "hunter2" {
		t.Fatalf("Open = %q, %v", v, err)
	}
	again, err := k.Seal(ctx, org, []byte("a"), []byte("hunter2"))
	if err != nil || bytes.Equal(again, sealed) {
		t.Errorf("sealing twice gave the same bytes (%v)", err)
	}
	if _, err := k.Open(ctx, org, []byte("b"), sealed); err == nil {
		t.Error("opened with another aad")
	}
	if _, err := k.Seal(ctx, other, []byte("a"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Open(ctx, other, []byte("a"), sealed); err == nil {
		t.Error("opened with another org's key")
	}
	tampered := bytes.Clone(sealed)
	tampered[len(tampered)-1] ^= 1
	if _, err := k.Open(ctx, org, []byte("a"), tampered); err == nil {
		t.Error("opened a tampered value")
	}
	if _, err := k.Open(ctx, uuid.New(), []byte("a"), sealed); !errors.Is(err, ErrNoKey) {
		t.Errorf("Open for an org without a key: %v", err)
	}
	if n := keys.count(); n != 2 {
		t.Errorf("%d data keys, want one per org", n)
	}
	row, err := keys.GetActiveOrgKey(ctx, org)
	if err != nil || row.KeyID != 1 || row.Kek != k.kekID || !strings.HasPrefix(row.Kek, "local:") || row.Algorithm != "AES-256-GCM" {
		t.Errorf("the org's key: %+v, %v", row, err)
	}

	// A second server, with the same key file, opens what the first sealed.
	k2 := New(k.kek, k.kekID, keys)
	if v, err := k2.Open(ctx, org, []byte("a"), sealed); err != nil || string(v) != "hunter2" {
		t.Errorf("another keyring: %q, %v", v, err)
	}
}

// An org with several keys seals with its active one, and opens with
// whichever sealed a value.
func TestKeysPerOrg(t *testing.T) {
	ctx := t.Context()
	keys := &memKeys{}
	kek, id, err := openKEK(ctx, filepath.Join(t.TempDir(), "key"), true)
	if err != nil {
		t.Fatal(err)
	}
	org := uuid.New()
	first, err := New(kek, id, keys).Seal(ctx, org, nil, []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	keys.retire(org)
	second, err := New(kek, id, keys).Seal(ctx, org, nil, []byte("two"))
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.BigEndian.Uint32(second[1:5]); got != 2 {
		t.Fatalf("sealed with key %d, want the active key 2", got)
	}
	if n := keys.count(); n != 2 {
		t.Fatalf("%d keys", n)
	}
	k := New(kek, id, keys)
	for _, c := range []struct {
		sealed []byte
		want   string
	}{{first, "one"}, {second, "two"}} {
		if v, err := k.Open(ctx, org, nil, c.sealed); err != nil || string(v) != c.want {
			t.Errorf("%q: %q, %v", c.want, v, err)
		}
	}
	// A value naming the org's other key is opened with that one, and fails.
	swapped := bytes.Clone(second)
	binary.BigEndian.PutUint32(swapped[1:5], 1)
	if _, err := k.Open(ctx, org, nil, swapped); err == nil || errors.Is(err, ErrNoKey) {
		t.Errorf("a value whose key ID names the other key: %v", err)
	}
	for _, id := range []uint32{0, 3, 1 << 31, 1<<32 - 1} {
		wrong := bytes.Clone(second)
		binary.BigEndian.PutUint32(wrong[1:5], id)
		if _, err := k.Open(ctx, org, nil, wrong); !errors.Is(err, ErrNoKey) {
			t.Errorf("key %d: %v", id, err)
		}
	}
}

func TestVersions(t *testing.T) {
	ctx := t.Context()
	keys := &memKeys{}
	k, err := Open(ctx, filepath.Join(t.TempDir(), "key"), keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	org := uuid.New()
	aad := AAD(org, uuid.New(), uuid.New())
	sealed, err := k.Seal(ctx, org, aad, []byte("v"))
	if err != nil {
		t.Fatal(err)
	}

	// Version 1 was [1][nonce][ciphertext], with the same additional data:
	// the migration that added key IDs made such a value version 2, key 1.
	a, err := k.dataKey(ctx, org, 1)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, a.NonceSize())
	_, _ = rand.Read(nonce)
	v1 := a.Seal(append([]byte{1}, nonce...), nonce, []byte("old"), aad)
	if _, err := k.Open(ctx, org, aad, v1); !errors.Is(err, ErrVersion) || !strings.Contains(err.Error(), "set the secret again") {
		t.Errorf("version 1: %v", err)
	}
	rewritten := append([]byte{2, 0, 0, 0, 1}, v1[1:]...)
	if v, err := k.Open(ctx, org, aad, rewritten); err != nil || string(v) != "old" {
		t.Errorf("version 1 rewritten: %q, %v", v, err)
	}

	newer := bytes.Clone(sealed)
	newer[0] = 3
	if _, err := k.Open(ctx, org, aad, newer); !errors.Is(err, ErrVersion) || !strings.Contains(err.Error(), "upgrade openetld") {
		t.Errorf("version 3: %v", err)
	}
	short := append([]byte{2, 0, 0, 0, 9}, make([]byte, 11)...)
	for _, bad := range [][]byte{nil, {0, 0, 0, 0, 1}, {2, 0, 0}, sealed[:5+11], short} {
		if _, err := k.Open(ctx, org, aad, bad); err == nil || errors.Is(err, ErrVersion) || errors.Is(err, ErrNoKey) || !strings.Contains(err.Error(), "not a sealed value") {
			t.Errorf("% x: %v", bad, err)
		}
	}

	// A key for an algorithm this binary doesn't know.
	other := uuid.New()
	keys.keys[other] = []db.OrgKey{{OrgID: other, KeyID: 1, Active: true, WrappedKey: []byte("x"), Kek: k.kekID, Algorithm: "AES-512-NEW"}}
	if _, err := k.Seal(ctx, other, nil, []byte("v")); err == nil || !strings.Contains(err.Error(), "upgrade openetld") {
		t.Errorf("an unknown algorithm: %v", err)
	}
}

func TestConcurrentFirstSealsShareOneKey(t *testing.T) {
	ctx := t.Context()
	keys := &memKeys{}
	kek, id, err := openKEK(ctx, filepath.Join(t.TempDir(), "key"), true)
	if err != nil {
		t.Fatal(err)
	}
	org := uuid.New()
	sealed := make([][]byte, 8)
	errs := make([]error, len(sealed))
	var wg sync.WaitGroup
	for i := range sealed {
		wg.Go(func() {
			// A keyring each, as servers have.
			sealed[i], errs[i] = New(kek, id, keys).Seal(ctx, org, nil, []byte("v"))
		})
	}
	wg.Wait()
	k := New(kek, id, keys)
	for i, s := range sealed {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		if v, err := k.Open(ctx, org, nil, s); err != nil || string(v) != "v" {
			t.Errorf("value %d: %q, %v", i, v, err)
		}
	}
	if n := keys.count(); n != 1 {
		t.Errorf("%d keys", n)
	}
}

func TestKeyFiles(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "sub", "secrets.key")
	keys := &memKeys{}
	org := uuid.New()

	k, err := Open(ctx, path, keys, []uuid.UUID{org})
	if err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(path)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("key file: %v, %v", fi, err)
	}
	if _, err := k.Seal(ctx, org, nil, []byte("v")); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(ctx, path, keys, []uuid.UUID{org})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	// Opening unwrapped the org's keys, so sealing needs neither the
	// database nor the key-encryption key.
	reads := keys.activeReads
	if _, err := reopened.Seal(ctx, org, nil, []byte("v")); err != nil || keys.activeReads != reads {
		t.Errorf("sealing after a reopen read the active key again (%v)", err)
	}

	if _, err := Open(ctx, filepath.Join(dir, "lost.key"), keys, []uuid.UUID{org}); err == nil || !strings.Contains(err.Error(), "doesn't exist, but secrets were sealed") {
		t.Errorf("a missing key file with sealed secrets: %v", err)
	}
	otherKey := bytes.Repeat([]byte{7}, 32)
	other := filepath.Join(dir, "other.key")
	if err := os.WriteFile(other, []byte(base64.StdEncoding.EncodeToString(otherKey)), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = Open(ctx, other, keys, []uuid.UUID{org})
	if err == nil || !strings.Contains(err.Error(), "can't unwrap") || !strings.Contains(err.Error(), k.kekID+" wrapped it") {
		t.Errorf("another key: %v", err)
	}
	bad := filepath.Join(dir, "bad.key")
	if err := os.WriteFile(bad, []byte("short"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, bad, &memKeys{}, nil); err == nil || !strings.Contains(err.Error(), "32-byte") {
		t.Errorf("a malformed key file: %v", err)
	}

	otherKeys := &memKeys{}
	k2, err := Open(ctx, other, otherKeys, nil)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := k2.Seal(ctx, org, nil, []byte("v"))
	if err != nil {
		t.Fatal(err)
	}
	u := "base64key://" + base64.URLEncoding.EncodeToString(otherKey)
	k3, err := Open(ctx, u, otherKeys, []uuid.UUID{org})
	if err != nil {
		t.Fatalf("the same key as a URL: %v", err)
	}
	if v, err := k3.Open(ctx, org, nil, sealed); err != nil || string(v) != "v" {
		t.Errorf("open with the URL's key: %q, %v", v, err)
	}
	if k3.kekID != k2.kekID || k2.kekID == k.kekID {
		t.Errorf("the same key as a file and a URL is %q and %q; another is %q", k2.kekID, k3.kekID, k.kekID)
	}
	if !regexp.MustCompile(`^local:[0-9a-f]{16}$`).MatchString(k2.kekID) {
		t.Errorf("a local key's ID is %q", k2.kekID)
	}
}

func TestKEKURLs(t *testing.T) {
	ctx := t.Context()
	if _, _, err := openKEK(ctx, "base64key://", true); err == nil {
		t.Error("base64key:// without a key opened")
	}
	if _, _, err := openKEK(ctx, "base64key://bm90IDMyIGJ5dGVz", true); err == nil || strings.Contains(err.Error(), "bm90IDMyIGJ5dGVz") {
		t.Errorf("a short base64key://: %v", err)
	}
	if _, _, err := openKEK(ctx, "nosuch://key", true); err == nil || !strings.Contains(err.Error(), "no driver registered") {
		t.Errorf("an unknown scheme: %v", err)
	}
	// The KMS drivers are registered; opening needs no network, but some
	// need credentials.
	for _, u := range []string{"awskms://alias/openetl?region=us-east-1", "gcpkms://projects/p/locations/l/keyRings/r/cryptoKeys/k", "azurekeyvault://v.vault.azure.net/keys/k"} {
		k, _, err := openKEK(ctx, u, true)
		if err != nil && strings.Contains(err.Error(), "no driver registered") {
			t.Errorf("%s: %v", u, err)
		}
		if k != nil {
			_ = k.Close()
		}
	}
}

// A local key's ID is its fingerprint however its URL spells the scheme.
func TestLocalKeyIDs(t *testing.T) {
	ctx := t.Context()
	key := base64.URLEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32))
	var ids []string
	for _, scheme := range []string{"base64key", "BASE64KEY", "Base64Key", "secrets+base64key", "secrets+keeper+base64key"} {
		k, id, err := openKEK(ctx, scheme+"://"+key, true)
		if err != nil {
			t.Fatalf("%s: %v", scheme, err)
		}
		_ = k.Close()
		if strings.Contains(id, strings.TrimRight(key, "=")) {
			t.Errorf("%s: the ID %q holds the key", scheme, id)
		}
		ids = append(ids, id)
	}
	for _, id := range ids[1:] {
		if id != ids[0] {
			t.Errorf("IDs %v differ", ids)
		}
	}
	if _, _, err := openKEK(ctx, "SECRETS+BASE64KEY://", true); err == nil || !strings.Contains(err.Error(), "needs a key") {
		t.Errorf("an empty key in another spelling: %v", err)
	}
	if got := driver("SECRETS+KEEPER+AWSKMS"); got != "awskms" {
		t.Errorf("driver = %q", got)
	}
}

// A KMS key's ID is its URL without the options that don't pick the key.
func TestKMSIDs(t *testing.T) {
	for in, want := range map[string]string{
		"awskms://alias/openetl?region=us-east-1&awssdk=v2&context_team=data": "awskms://alias/openetl?region=us-east-1",
		"awskms:///arn:aws:kms:ap-southeast-2:1:key/k":                        "awskms:///arn:aws:kms:ap-southeast-2:1:key/k",
		"gcpkms://projects/p/locations/l/keyRings/r/cryptoKeys/k":             "gcpkms://projects/p/locations/l/keyRings/r/cryptoKeys/k",
		"azurekeyvault://v.vault.azure.net/keys/k?algorithm=RSA-OAEP-256":     "azurekeyvault://v.vault.azure.net/keys/k",
		"secrets+AWSKMS://alias/openetl?region=us-east-1":                     "awskms://alias/openetl?region=us-east-1",
	} {
		u, err := url.Parse(in)
		if err != nil {
			t.Fatal(err)
		}
		if got := kmsID(driver(u.Scheme), u); got != want {
			t.Errorf("%s: %s, want %s", in, got, want)
		}
	}
}
