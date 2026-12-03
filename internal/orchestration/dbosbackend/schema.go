package dbosbackend

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/openetl-io/openetl/internal/platform/telemetry"
)

// schemaLock keeps two orchestrators starting at once from making the schema
// together.
const schemaLock = 7236401

// schemaFormat is the openetl schema's format. openetld runs against a schema
// whose format is at most its own, and refuses one whose format is higher
// before it changes anything.
//
// Raise it with a step after which a binary of the previous format would go
// wrong: one that drops, renames or retypes a table or column that binary
// uses, adds a NOT NULL column without a default or a constraint that its
// writes break, or changes what rows mean. Leave it for what older binaries
// live with: new tables, nullable or defaulted columns and indexes. So a
// binary also runs against a schema with steps it doesn't have, while the
// format is at most its own.
const schemaFormat = 1

// steps make the openetl schema: steps[i] takes it from version i to i+1. A
// change to the schema is a step at the end; a step that has shipped never
// changes.
var steps = []string{
	`
CREATE TABLE IF NOT EXISTS openetl.generations (
	id         text PRIMARY KEY,
	generation int  NOT NULL
);

CREATE TABLE IF NOT EXISTS openetl.schedules (
	id            text        PRIMARY KEY,
	every_ms      bigint      NOT NULL,
	cron          text        NOT NULL,
	jitter_ms     bigint      NOT NULL,
	workflow_id   text        NOT NULL,
	workflow      text        NOT NULL,
	input         bytea       NOT NULL,
	org           text        NOT NULL,
	paused        boolean     NOT NULL,
	-- When it's next due, and that with its jitter.
	due           timestamptz NOT NULL,
	fire_at       timestamptz NOT NULL,
	-- The row of the workflow it started last.
	last_workflow text        NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS schedules_fire_at ON openetl.schedules (fire_at) WHERE NOT paused;

CREATE TABLE IF NOT EXISTS openetl.executors (
	id          text        PRIMARY KEY,
	version     text        NOT NULL,
	reported_at timestamptz NOT NULL
);
`,
}

// versionTable records the schema's version. Every openetld reads it before
// it changes the schema, so its columns stay as they are.
const versionTable = `
CREATE SCHEMA IF NOT EXISTS openetl;

CREATE TABLE IF NOT EXISTS openetl.schema_version (
	id             boolean PRIMARY KEY DEFAULT true CHECK (id),
	-- How many steps made it.
	version        int     NOT NULL,
	-- The highest format of the binaries that made it, and the release that
	-- raised it to that.
	format         int     NOT NULL,
	format_release text    NOT NULL,
	-- The release that opened it last.
	release        text    NOT NULL
);
`

// schemaVersion is the schema_version table's row.
type schemaVersion struct {
	Version       int
	Format        int
	FormatRelease string
	Release       string
}

// plan is what a binary of format and release, with steps, does to a schema
// at cur, which is nil if it has no version yet: the steps to run, and the
// version after them. It refuses a schema whose format is higher.
func plan(cur *schemaVersion, steps []string, format int, release string) ([]string, schemaVersion, error) {
	next := schemaVersion{Version: len(steps), Format: format, FormatRelease: release, Release: release}
	if cur == nil {
		return steps, next, nil
	}
	if cur.Format > format {
		return nil, schemaVersion{}, fmt.Errorf("it is in format %d, which openetld %s set, and this openetld (%s) runs only on format %d or lower; it changed nothing. Upgrade openetld to %s or later",
			cur.Format, cur.FormatRelease, release, format, cur.FormatRelease)
	}
	if cur.Format == format {
		next.FormatRelease = cur.FormatRelease
	}
	if cur.Version >= len(steps) {
		next.Version = cur.Version
		return nil, next, nil
	}
	return steps[cur.Version:], next, nil
}

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, schemaLock); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, versionTable); err != nil {
			return err
		}
		var cur *schemaVersion
		var r schemaVersion
		err := tx.QueryRow(ctx, `SELECT version, format, format_release, release FROM openetl.schema_version`).Scan(&r.Version, &r.Format, &r.FormatRelease, &r.Release)
		switch {
		case err == nil:
			cur = &r
		case !errors.Is(err, pgx.ErrNoRows):
			return err
		}
		run, next, err := plan(cur, steps, schemaFormat, telemetry.Version())
		if err != nil {
			return err
		}
		for _, s := range run {
			if _, err := tx.Exec(ctx, s); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `INSERT INTO openetl.schema_version (version, format, format_release, release) VALUES ($1, $2, $3, $4)
			ON CONFLICT (id) DO UPDATE SET version = EXCLUDED.version, format = EXCLUDED.format, format_release = EXCLUDED.format_release, release = EXCLUDED.release`,
			next.Version, next.Format, next.FormatRelease, next.Release)
		return err
	})
}
