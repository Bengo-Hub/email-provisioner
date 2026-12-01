// Package adminaudit keeps the append-only log of actions taken through the webmail admin console
// (suspend, reactivate, password reset and so on). mail-ui writes an entry after each action and
// reads the log back for tenant admins and platform owners.
package adminaudit

import (
	"context"
	"errors"
	"time"
)

// Results an entry may carry.
const (
	ResultOK     = "ok"
	ResultDenied = "denied"
	ResultFailed = "failed"
)

// Field limits, matching the column sizes in the Ent schema.
const (
	MaxActorLen      = 320
	MaxTenantIDLen   = 64
	MaxTenantSlugLen = 128
	MaxActionLen     = 64
	MaxTargetLen     = 320
	// MaxMetadataBytes caps the serialized metadata map.
	MaxMetadataBytes = 4096
)

// Entry is one audit log row.
type Entry struct {
	ID         string         `json:"id"`
	CreatedAt  time.Time      `json:"created_at"`
	Actor      string         `json:"actor"`
	TenantID   string         `json:"tenant_id"`
	TenantSlug string         `json:"tenant_slug"`
	Action     string         `json:"action"`
	Target     string         `json:"target"`
	Result     string         `json:"result"`
	Metadata   map[string]any `json:"metadata"`
}

// ListQuery selects a page of entries, newest first. An empty TenantID with AllTenants false is
// rejected by the HTTP layer, so a missing tenant never silently means every tenant.
type ListQuery struct {
	TenantID   string
	AllTenants bool
	// Before, when set, returns only entries created strictly before it (the next page).
	Before time.Time
	Limit  int
}

// Store persists and lists entries.
type Store interface {
	Create(ctx context.Context, e Entry) (string, error)
	List(ctx context.Context, q ListQuery) ([]Entry, error)
}

// ErrNotReady means the audit database is not configured or not migrated yet.
var ErrNotReady = errors.New("audit log not ready")

// ValidResult reports whether r is one of the accepted results.
func ValidResult(r string) bool {
	return r == ResultOK || r == ResultDenied || r == ResultFailed
}
