-- +goose Up
-- The database's one row about itself. Every openetld reads it before it
-- migrates, and refuses a format higher than its own (store.Format), so its
-- columns stay as they are.
CREATE TABLE install (
    id             boolean PRIMARY KEY DEFAULT true CHECK (id),
    -- The highest format of the binaries that migrated the database, and
    -- the release that raised it to that.
    format         integer NOT NULL,
    format_release text NOT NULL,
    -- The release that migrated it last.
    release        text NOT NULL,
    update_time    timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE install;
