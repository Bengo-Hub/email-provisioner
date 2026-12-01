// Package schema holds email-provisioner's Ent schemas.
package schema

import (
	"time"

	"entgo.io/ent"
	"entgo.io/ent/schema/field"
	"entgo.io/ent/schema/index"
	"github.com/google/uuid"
)

// AdminAuditEntry records one admin action taken through the webmail admin console, such as
// suspending a mailbox or resetting its password. Rows are append-only: the service exposes no
// update or delete path for them.
type AdminAuditEntry struct {
	ent.Schema
}

// Fields of AdminAuditEntry.
func (AdminAuditEntry) Fields() []ent.Field {
	return []ent.Field{
		field.UUID("id", uuid.UUID{}).
			Default(uuid.New).
			Immutable(),
		field.Time("created_at").
			Default(time.Now).
			Immutable(),
		field.String("actor").
			MaxLen(320).
			Immutable().
			Comment("Email of the person who took the action"),
		field.String("tenant_id").
			MaxLen(64).
			Optional().
			Default("").
			Immutable().
			Comment("auth-api tenant UUID as text; empty for a platform-wide action"),
		field.String("tenant_slug").
			MaxLen(128).
			Optional().
			Default("").
			Immutable(),
		field.String("action").
			MaxLen(64).
			Immutable().
			Comment("For example mailbox.suspend"),
		field.String("target").
			MaxLen(320).
			Optional().
			Default("").
			Immutable().
			Comment("The address or domain acted on"),
		field.Enum("result").
			Values("ok", "denied", "failed").
			Immutable(),
		field.JSON("metadata", map[string]any{}).
			Optional().
			Immutable().
			Comment("Role, via, detail, request IP and anything else worth keeping"),
	}
}

// Indexes of AdminAuditEntry.
func (AdminAuditEntry) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("tenant_id", "created_at"),
		index.Fields("created_at"),
	}
}
