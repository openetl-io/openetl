package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Format is the metadata database's format. openetld runs against a database
// whose format is at most its own, and refuses one whose format is higher
// before it migrates anything.
//
// Raise it in the change after which a binary of the previous Format would go
// wrong against the database: one whose migrations drop or rename a table or
// column that binary uses, change a column's type or meaning, add a NOT NULL
// column without a default or a constraint that binary's writes break, or one
// that writes rows that binary would misread. Leave it for what older
// binaries live with: new tables, nullable or defaulted columns, indexes,
// partitions, and rows only newer code reads.
//
// So a binary also starts against a database with migrations it doesn't
// have, which newer binaries applied, while the format is at most its own:
// by the rule above, those migrations are additive.
const Format = 1

// migrateLock makes Migrate's turns whole, from reading the format to
// recording it after the migrations: a binary that starts while a newer one
// migrates waits, then refuses.
const migrateLock = "openetl.migrate"

// TooNewError refuses a database whose format is higher than this binary's.
type TooNewError struct {
	// The database's format, and the release that raised it to that.
	Format  int
	Release string
	// This binary's.
	Binary        int
	BinaryRelease string
}

func (e *TooNewError) Error() string {
	return fmt.Sprintf("store: the metadata database is in format %d, which openetld %s set, and this openetld (%s) runs only on format %d or lower; it changed nothing. Upgrade openetld to %s or later",
		e.Format, e.Release, e.BinaryRelease, e.Binary, e.Release)
}

// install is the install table's row.
type install struct {
	// The highest format of the binaries that migrated the database, and the
	// release that raised it to that.
	Format        int
	FormatRelease string
	// The release that migrated it last.
	Release string
}

// claim is the row that a binary of format and release writes over cur, which
// is nil if there's none yet, or why it mustn't run against the database.
func claim(cur *install, format int, release string) (install, error) {
	next := install{Format: format, FormatRelease: release, Release: release}
	if cur == nil {
		return next, nil
	}
	if cur.Format > format {
		return install{}, &TooNewError{Format: cur.Format, Release: cur.FormatRelease, Binary: format, BinaryRelease: release}
	}
	if cur.Format == format {
		next.FormatRelease = cur.FormatRelease
	}
	return next, nil
}

// claimFormat refuses a database whose format is higher than this binary's,
// and records this binary's. Without an install table, which a database gets
// from its first migrations, it does nothing.
func claimFormat(ctx context.Context, conn *pgx.Conn, release string) error {
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT to_regclass('install') IS NOT NULL").Scan(&exists); err != nil {
		return fmt.Errorf("store: the database's format: %w", err)
	}
	if !exists {
		return nil
	}
	var cur *install
	var r install
	err := conn.QueryRow(ctx, "SELECT format, format_release, release FROM install").Scan(&r.Format, &r.FormatRelease, &r.Release)
	switch {
	case err == nil:
		cur = &r
	case !errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("store: the database's format: %w", err)
	}
	next, err := claim(cur, Format, release)
	if err != nil {
		return err
	}
	if _, err := conn.Exec(ctx, `INSERT INTO install (format, format_release, release) VALUES ($1, $2, $3)
		ON CONFLICT (id) DO UPDATE SET format = EXCLUDED.format, format_release = EXCLUDED.format_release, release = EXCLUDED.release, update_time = now()`,
		next.Format, next.FormatRelease, next.Release); err != nil {
		return fmt.Errorf("store: record the database's format: %w", err)
	}
	return nil
}
