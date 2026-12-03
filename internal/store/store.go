// Package store is the metadata database. Every query outside the orgs
// table is scoped by org_id; TestQueriesAreOrgScoped checks it.
package store

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/openetl-io/openetl/internal/platform/telemetry"
	"github.com/openetl-io/openetl/internal/store/db"
)

//go:embed migrations/*.sql
var migrations embed.FS

type Store struct {
	*db.Queries
	pool *pgxpool.Pool
}

func Open(ctx context.Context, url string) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: connect: %w", err)
	}
	return &Store{Queries: db.New(pool), pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

// Listen calls notify with the payload of each notification on channel, on a
// connection of its own, until ctx ends or the connection fails.
func (s *Store) Listen(ctx context.Context, channel string, notify func(payload string)) error {
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{channel}.Sanitize()); err != nil {
		return err
	}
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		notify(n.Payload)
	}
}

// Migrate applies pending migrations, and creates the audit log's
// partitions for this month and the next and the checkpoint mirror's for
// today and tomorrow. Before it migrates, it refuses a database whose Format
// is higher than this binary's with a *TooNewError. Concurrent callers wait on
// a session lock.
func (s *Store) Migrate(ctx context.Context) error {
	if err := s.migrate(ctx); err != nil {
		return err
	}
	now := time.Now()
	if err := s.EnsureAuditPartitions(ctx, now); err != nil {
		return err
	}
	return s.EnsureMirrorPartitions(ctx, now)
}

func (s *Store) migrate(ctx context.Context) error {
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		return fmt.Errorf("store: connect: %w", err)
	}
	// Closing the connection lets the lock go.
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(hashtext($1))", migrateLock); err != nil {
		return fmt.Errorf("store: migrate: %w", err)
	}
	release := telemetry.Version()
	// Before the migrations, so that an older binary refuses once they've
	// started; and after, for a database that had no install table.
	if err := claimFormat(ctx, conn, release); err != nil {
		return err
	}
	if err := s.up(ctx); err != nil {
		return err
	}
	return claimFormat(ctx, conn, release)
}

func (s *Store) up(ctx context.Context) error {
	sqlDB := stdlib.OpenDBFromPool(s.pool)
	defer func() { _ = sqlDB.Close() }()
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return err
	}
	dir, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, sqlDB, dir, goose.WithSessionLocker(locker))
	if err != nil {
		return fmt.Errorf("store: migrations: %w", err)
	}
	if _, err := p.Up(ctx); err != nil {
		return fmt.Errorf("store: migrate: %w", err)
	}
	return nil
}

// Tx runs f in a transaction, and commits if f returns nil.
func (s *Store) Tx(ctx context.Context, f func(q *db.Queries) error) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error { return f(s.WithTx(tx)) })
}

// Tenant is the install's one org and its default workspace.
type Tenant struct {
	Org       uuid.UUID
	Workspace uuid.UUID
}

const DefaultName = "default"

// Bootstrap creates the default org and workspace, and dataPlane, unless
// they exist. Then it runs then, if set, in the same transaction, which
// holds the bootstrap lock.
func (s *Store) Bootstrap(ctx context.Context, dataPlane string, then func(q *db.Queries, org uuid.UUID) error) (Tenant, error) {
	var t Tenant
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext('openetl.bootstrap'))"); err != nil {
			return err
		}
		q := s.WithTx(tx)
		org, err := q.FirstOrg(ctx)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			t.Org = uuid.New()
			if err := q.CreateOrg(ctx, db.CreateOrgParams{ID: t.Org, Name: DefaultName}); err != nil {
				return err
			}
		case err != nil:
			return err
		default:
			t.Org = org.ID
		}
		if err := q.CreateWorkspace(ctx, db.CreateWorkspaceParams{OrgID: t.Org, ID: uuid.New(), Name: DefaultName}); err != nil {
			return err
		}
		ws, err := q.GetWorkspace(ctx, db.GetWorkspaceParams{OrgID: t.Org, Name: DefaultName})
		if err != nil {
			return err
		}
		t.Workspace = ws.ID
		if err := q.CreateDataPlane(ctx, db.CreateDataPlaneParams{ID: dataPlane, OrgID: t.Org}); err != nil {
			return err
		}
		if then != nil {
			return then(q, t.Org)
		}
		return nil
	})
	if err != nil {
		return t, fmt.Errorf("store: bootstrap: %w", err)
	}
	return t, nil
}

// IsForeignKeyViolation reports whether err is a foreign key violation, such
// as deleting a source a pipeline uses.
func IsForeignKeyViolation(err error) bool {
	pe, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pe.Code == "23503"
}

func IsUniqueViolation(err error) bool {
	pe, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pe.Code == "23505"
}
