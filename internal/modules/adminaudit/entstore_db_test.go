package adminaudit

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/bengobox/email-provisioner/internal/platform/database"
)

// Postgres-backed; skipped unless TEST_DATABASE_URL is set. It migrates the database it is given.
func TestEntStoreCreateAndListPerTenant(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := database.Migrate(ctx, url); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	client, db, err := database.Open(url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store := NewEntStore(client)

	tenantA := "tenant-a-" + time.Now().Format("150405.000000")
	tenantB := tenantA + "-b"
	for i, tn := range []string{tenantA, tenantA, tenantB} {
		if _, err := store.Create(ctx, Entry{
			Actor: "owner@acme.example", TenantID: tn, Action: "mailbox.suspend",
			Target: "user@acme.example", Result: ResultOK, Metadata: map[string]any{"i": i},
		}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := store.List(ctx, ListQuery{TenantID: tenantA, Limit: 10})
	if err != nil || len(got) != 2 {
		t.Fatalf("tenant A: %v, %d entries", err, len(got))
	}
	for _, e := range got {
		if e.TenantID != tenantA {
			t.Fatalf("leaked entry %+v", e)
		}
	}
	if !got[0].CreatedAt.After(got[1].CreatedAt) && !got[0].CreatedAt.Equal(got[1].CreatedAt) {
		t.Fatal("not newest first")
	}
	page, err := store.List(ctx, ListQuery{TenantID: tenantA, Before: got[0].CreatedAt, Limit: 10})
	if err != nil || len(page) != 1 {
		t.Fatalf("before page: %v, %d entries", err, len(page))
	}
	all, err := store.List(ctx, ListQuery{AllTenants: true, Limit: 3})
	if err != nil || len(all) != 3 {
		t.Fatalf("all tenants: %v, %d entries", err, len(all))
	}
}
