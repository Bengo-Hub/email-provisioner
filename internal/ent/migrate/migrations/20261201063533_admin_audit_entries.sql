-- Create "admin_audit_entries" table
CREATE TABLE "admin_audit_entries" ("id" uuid NOT NULL, "created_at" timestamptz NOT NULL, "actor" character varying NOT NULL, "tenant_id" character varying NULL DEFAULT '', "tenant_slug" character varying NULL DEFAULT '', "action" character varying NOT NULL, "target" character varying NULL DEFAULT '', "result" character varying NOT NULL, "metadata" jsonb NULL, PRIMARY KEY ("id"));
-- Create index "adminauditentry_created_at" to table: "admin_audit_entries"
CREATE INDEX "adminauditentry_created_at" ON "admin_audit_entries" ("created_at");
-- Create index "adminauditentry_tenant_id_created_at" to table: "admin_audit_entries"
CREATE INDEX "adminauditentry_tenant_id_created_at" ON "admin_audit_entries" ("tenant_id", "created_at");
