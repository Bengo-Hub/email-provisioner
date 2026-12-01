// Package database opens email-provisioner's own Postgres database and migrates it.
//
// The database holds only the admin audit log. Nothing else in the service depends on it, so
// callers must treat it as optional: the bridge keeps consuming licence events and serving its
// other routes when the database is missing or unreachable.
package database

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"entgo.io/ent/dialect/sql/schema"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" driver

	"github.com/bengobox/email-provisioner/internal/ent"
	"github.com/bengobox/email-provisioner/internal/ent/migrate"
)

// migrationLockKey serializes migrations across replicas, so two pods starting together never run
// the same DDL at once (the pos-api outage of 2026-07-26). It is stable and unique per service
// because every service shares one Postgres instance ("EMPV", email-provisioner).
const migrationLockKey int64 = 0x454D_5056

// Open returns an Ent client over a pooled connection to url. It does not dial: the first query
// does, so an unreachable server never blocks the caller here.
func Open(url string) (*ent.Client, *sql.DB, error) {
	db, err := sql.Open("pgx", url)
	if err != nil {
		return nil, nil, fmt.Errorf("open database: %w", err)
	}
	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)
	db.SetConnMaxIdleTime(5 * time.Minute)
	return ent.NewClient(ent.Driver(entsql.OpenDB(dialect.Postgres, db))), db, nil
}

// Migrate applies the Ent schema to the database at url. It runs on a single connection that holds
// a Postgres advisory lock for the whole run, so only one replica migrates at a time and the rest
// wait, then find nothing to do. ctx bounds the wait for the lock as well as the migration.
func Migrate(ctx context.Context, url string) error {
	db, err := sql.Open("pgx", url)
	if err != nil {
		return fmt.Errorf("open migration database: %w", err)
	}
	defer db.Close()

	// One connection: the advisory lock and every migration statement share one session.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if _, err := db.ExecContext(ctx, "SELECT pg_advisory_lock($1)", migrationLockKey); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = db.ExecContext(unlockCtx, "SELECT pg_advisory_unlock($1)", migrationLockKey)
	}()

	client := ent.NewClient(ent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	if err := client.Schema.Create(ctx, schema.WithDir(migrate.Dir)); err != nil {
		return fmt.Errorf("apply schema: %w", err)
	}
	return nil
}
