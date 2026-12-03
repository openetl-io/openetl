//go:build integration

package store

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"io/fs"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"gocloud.dev/secrets/localsecrets"

	"github.com/openetl-io/openetl/internal/secrets"
	"github.com/openetl-io/openetl/internal/store/db"
	"github.com/openetl-io/openetl/internal/store/storetest"
)

// A value sealed before data keys had IDs opens after the migration that
// gave them IDs, as the org's one key became its key 1.
func TestSealedValuesOpenAfterKeyIDs(t *testing.T) {
	ctx := t.Context()
	url := storetest.NewDatabase(t)
	s, err := Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	sqlDB := stdlib.OpenDBFromPool(s.pool)
	defer func() { _ = sqlDB.Close() }()
	dir, err := fs.Sub(migrations, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	p, err := goose.NewProvider(goose.DialectPostgres, sqlDB, dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.UpTo(ctx, 10); err != nil {
		t.Fatal(err)
	}

	kek, err := localsecrets.NewRandomKey()
	if err != nil {
		t.Fatal(err)
	}
	dek := make([]byte, 32)
	_, _ = rand.Read(dek)
	wrapped, err := localsecrets.NewKeeper(kek).Encrypt(ctx, dek)
	if err != nil {
		t.Fatal(err)
	}
	b, err := aes.NewCipher(dek)
	if err != nil {
		t.Fatal(err)
	}
	a, err := cipher.NewGCM(b)
	if err != nil {
		t.Fatal(err)
	}
	org, ws, id := uuid.New(), uuid.New(), uuid.New()
	nonce := make([]byte, a.NonceSize())
	_, _ = rand.Read(nonce)
	old := a.Seal(append([]byte{1}, nonce...), nonce, []byte("hunter2"), secrets.AAD(org, ws, id))
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	for _, q := range []string{
		`INSERT INTO orgs (id, name) VALUES (@org, 'o')`,
		`INSERT INTO workspaces (org_id, id, name) VALUES (@org, @ws, 'default')`,
		`INSERT INTO org_keys (org_id, wrapped_key) VALUES (@org, @wrapped)`,
		`INSERT INTO secrets (org_id, workspace_id, id, name, ciphertext, revision) VALUES (@org, @ws, @id, 's', @old, 1)`,
	} {
		if _, err := conn.Exec(ctx, q, pgx.NamedArgs{"org": org, "ws": ws, "id": id, "wrapped": wrapped, "old": old}); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	keys, err := s.ListOrgKeys(ctx, org)
	if err != nil || len(keys) != 1 || keys[0].KeyID != 1 || !keys[0].Active || keys[0].Kek != "" || keys[0].Algorithm != "AES-256-GCM" {
		t.Fatalf("keys %+v, %v", keys, err)
	}
	k, err := secrets.Open(ctx, "base64key://"+base64.URLEncoding.EncodeToString(kek[:]), s, []uuid.UUID{org})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = k.Close() }()
	r, err := s.GetSecret(ctx, db.GetSecretParams{OrgID: org, WorkspaceID: ws, Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := k.Open(ctx, org, secrets.AAD(org, ws, id), r.Ciphertext); err != nil || string(v) != "hunter2" {
		t.Errorf("the value: %q, %v", v, err)
	}
}
