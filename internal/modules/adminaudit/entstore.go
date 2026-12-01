package adminaudit

import (
	"context"
	"fmt"

	"github.com/bengobox/email-provisioner/internal/ent"
	"github.com/bengobox/email-provisioner/internal/ent/adminauditentry"
)

// EntStore is the Postgres-backed Store.
type EntStore struct {
	client *ent.Client
}

// NewEntStore wraps an Ent client whose schema is already migrated.
func NewEntStore(client *ent.Client) *EntStore {
	return &EntStore{client: client}
}

// Create inserts one entry and returns its id.
func (s *EntStore) Create(ctx context.Context, e Entry) (string, error) {
	c := s.client.AdminAuditEntry.Create().
		SetActor(e.Actor).
		SetTenantID(e.TenantID).
		SetTenantSlug(e.TenantSlug).
		SetAction(e.Action).
		SetTarget(e.Target).
		SetResult(adminauditentry.Result(e.Result))
	if len(e.Metadata) > 0 {
		c.SetMetadata(e.Metadata)
	}
	row, err := c.Save(ctx)
	if err != nil {
		return "", fmt.Errorf("insert audit entry: %w", err)
	}
	return row.ID.String(), nil
}

// List returns entries newest first.
func (s *EntStore) List(ctx context.Context, q ListQuery) ([]Entry, error) {
	query := s.client.AdminAuditEntry.Query()
	if !q.AllTenants {
		query = query.Where(adminauditentry.TenantID(q.TenantID))
	}
	if !q.Before.IsZero() {
		query = query.Where(adminauditentry.CreatedAtLT(q.Before))
	}
	rows, err := query.
		Order(ent.Desc(adminauditentry.FieldCreatedAt), ent.Desc(adminauditentry.FieldID)).
		Limit(q.Limit).
		All(ctx)
	if err != nil {
		return nil, fmt.Errorf("list audit entries: %w", err)
	}
	out := make([]Entry, 0, len(rows))
	for _, r := range rows {
		out = append(out, Entry{
			ID:         r.ID.String(),
			CreatedAt:  r.CreatedAt,
			Actor:      r.Actor,
			TenantID:   r.TenantID,
			TenantSlug: r.TenantSlug,
			Action:     r.Action,
			Target:     r.Target,
			Result:     string(r.Result),
			Metadata:   r.Metadata,
		})
	}
	return out, nil
}
