-- +goose Up
-- An org's data keys. Each sealed value names the key that sealed it by
-- key_id, which counts from 1 in each org; the active key seals new values.
ALTER TABLE org_keys DROP CONSTRAINT org_keys_pkey;
ALTER TABLE org_keys
    ADD COLUMN key_id integer NOT NULL DEFAULT 1 CHECK (key_id > 0),
    ADD COLUMN active boolean NOT NULL DEFAULT true,
    -- The key-encryption key that wrapped it: local:FINGERPRINT for a key
    -- file or a base64key:// URL, or the KMS key's URL without its options
    -- but region. Empty for the keys that orgs had before this migration.
    ADD COLUMN kek text NOT NULL DEFAULT '',
    -- What it seals values with.
    ADD COLUMN algorithm text NOT NULL DEFAULT 'AES-256-GCM';
ALTER TABLE org_keys
    ALTER COLUMN key_id DROP DEFAULT,
    ALTER COLUMN active DROP DEFAULT,
    ALTER COLUMN kek DROP DEFAULT,
    ALTER COLUMN algorithm DROP DEFAULT,
    ADD PRIMARY KEY (org_id, key_id);
CREATE UNIQUE INDEX org_keys_active ON org_keys (org_id) WHERE active;

-- A sealed value was [1][nonce][ciphertext] and is [2][key ID, 4 bytes,
-- big-endian][nonce][ciphertext], with the same additional data: the org's
-- one key is its key 1.
UPDATE secrets SET ciphertext = decode('0200000001', 'hex') || substring(ciphertext FROM 2)
WHERE substring(ciphertext FROM 1 FOR 1) = decode('01', 'hex');

-- +goose Down
UPDATE secrets SET ciphertext = decode('01', 'hex') || substring(ciphertext FROM 6)
WHERE substring(ciphertext FROM 1 FOR 5) = decode('0200000001', 'hex');
DELETE FROM org_keys WHERE NOT active;
DROP INDEX org_keys_active;
ALTER TABLE org_keys DROP CONSTRAINT org_keys_pkey;
ALTER TABLE org_keys
    DROP COLUMN algorithm,
    DROP COLUMN kek,
    DROP COLUMN active,
    DROP COLUMN key_id,
    ADD PRIMARY KEY (org_id);
