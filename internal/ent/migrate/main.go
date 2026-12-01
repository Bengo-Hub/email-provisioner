//go:build ignore

// Generates a versioned Atlas migration from the Ent schema:
//
//	go run -mod=mod internal/ent/migrate/main.go <name>
//
// It replays the existing migrations into the ent_dev schema of a local Postgres database (the
// local email_provisioner database by default) and writes the difference as a new file.
package main

import (
	"context"
	"log"
	"os"
	"strings"

	atlasmigrate "ariga.io/atlas/sql/migrate"
	"entgo.io/ent/dialect"
	"entgo.io/ent/dialect/sql/schema"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/lib/pq"

	"github.com/bengobox/email-provisioner/internal/ent/migrate"
)

func main() {
	ctx := context.Background()
	dir, err := atlasmigrate.NewLocalDir("internal/ent/migrate/migrations")
	if err != nil {
		log.Fatalf("failed creating atlas migration directory: %v", err)
	}
	opts := []schema.MigrateOption{
		schema.WithDir(dir),
		schema.WithMigrationMode(schema.ModeReplay),
		schema.WithDialect(dialect.Postgres),
		schema.WithFormatter(atlasmigrate.DefaultFormatter),
	}
	if len(os.Args) != 2 {
		log.Fatalln("migration name is required. use: 'go run -mod=mod internal/ent/migrate/main.go <name>'")
	}

	// The ent_dev schema is a clean dev database for Atlas to compute the diff in.
	dbURL := os.Getenv("POSTGRES_URL")
	if dbURL == "" {
		dbURL = "postgres://postgres:postgres@localhost:5432/email_provisioner?sslmode=disable"
	}
	devURL := dbURL
	if strings.Contains(devURL, "?") {
		devURL += "&search_path=ent_dev"
	} else {
		devURL += "?search_path=ent_dev"
	}

	if err := migrate.NamedDiff(ctx, devURL, os.Args[1], opts...); err != nil {
		log.Fatalf("failed generating migration: %v", err)
	}
}
