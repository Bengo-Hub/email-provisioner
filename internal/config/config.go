// Package config loads email-provisioner's runtime configuration.
package config

import (
	"strings"
	"time"

	"github.com/joho/godotenv"
	"github.com/kelseyhightower/envconfig"
)

// Config is email-provisioner's full runtime configuration. This service is
// deliberately a "dumb bridge" (see .claude/plans/codevertex-email-hosting-service-plan.md
// Part 3): NATS consumption plus calls out to Stalwart's REST API. Its only database is the
// optional admin audit log (PostgresURL below).
type Config struct {
	Port int `envconfig:"PORT" default:"8080"`

	EventsNATSURL string `envconfig:"EVENTS_NATS_URL" required:"true"`

	// RedisAddr: declared for the Part 3E caching layer, not yet wired into any
	// code path — not required until a Redis client actually exists.
	RedisAddr string `envconfig:"REDIS_ADDR"`

	StalwartAdminURL      string `envconfig:"STALWART_ADMIN_URL" required:"true"`
	StalwartAdminUser     string `envconfig:"STALWART_ADMIN_USER" default:"admin"`
	StalwartAdminPassword string `envconfig:"STALWART_ADMIN_PASSWORD" required:"true"`

	// Credential-delivery (plan §13.2's flagged gap): rather than ever putting
	// Stalwart's own randomly-generated initial mailbox secret on the wire
	// (NATS is at-least-once/replayable, email isn't much better), a freshly
	// provisioned mailbox gets a signed, time-limited "choose your password"
	// link instead. ProvisioningTokenSecret must match mail-ui's own copy —
	// see mail-ui/src/lib/setup-token.ts, which verifies the same HMAC.
	//
	// Deliberately NOT required: this is a new, additive feature — a
	// not-yet-provisioned secret must degrade to "setup links aren't sent
	// yet" (see the empty-secret guard in modules/events/license_events.go),
	// never to "the whole bridge won't start." A required field here once
	// crash-looped this service in production the moment this code deployed
	// ahead of the Secret existing (2026-08-18) — do not reintroduce that
	// failure mode by making any new, non-critical config required.
	ProvisioningTokenSecret string `envconfig:"PROVISIONING_TOKEN_SECRET"`
	MailUIBaseURL           string `envconfig:"MAIL_UI_BASE_URL" default:"https://webmail.codevertexafrica.com"`
	PlatformFromEmail       string `envconfig:"PLATFORM_FROM_EMAIL" default:"no-reply@codevertexafrica.com"`

	// SubscriptionsAPIBaseURL is subscriptions-api's in-cluster origin; the sending-limits
	// reconciler reads each mailbox's plan limits from it.
	SubscriptionsAPIBaseURL string `envconfig:"SUBSCRIPTION_BASE_URL"`
	// InternalServiceKey guards every /internal/* route (X-API-Key, httpware.ValidServiceKey).
	// Optional at startup: when it is empty the routes refuse every call (fail closed) and the
	// service logs that once, rather than refusing to start.
	InternalServiceKey string `envconfig:"INTERNAL_SERVICE_KEY"`

	SecurityJWKSURL string `envconfig:"SECURITY_JWKS_URL"`

	// DeliveryWebhookURLPrefix limits where the delivery webhook may point. The internal route
	// accepts a url, so without this any pod in the cluster could make Stalwart post bounce data
	// to an address of its choosing. Optional with a safe default; never make it required.
	DeliveryWebhookURLPrefix string `envconfig:"DELIVERY_WEBHOOK_URL_PREFIX" default:"http://notifications-api.notifications.svc.cluster.local:4000/"`

	// RedisPassword pairs with RedisAddr. Optional.
	RedisPassword string `envconfig:"REDIS_PASSWORD"`

	// Support inbound reader (ticketing Sprint 11). Every field is optional with a safe default and
	// the reader stays off while SupportInboundAccounts is empty. It also stays off, with a log
	// line, when Redis or object storage (OBJECT_STORAGE_*, read by httpware/objectstore) is
	// missing, since it needs both to run safely. Never make any of these required.
	//
	// SupportInboundAccounts is a comma list of Stalwart mailboxes to read, for example
	// "support@codevertexafrica.com,ingest@support.codevertexafrica.com".
	SupportInboundAccounts string        `envconfig:"SUPPORT_INBOUND_ACCOUNTS"`
	SupportInboundInterval time.Duration `envconfig:"SUPPORT_INBOUND_INTERVAL" default:"30s"`
	SupportInboundBatch    int           `envconfig:"SUPPORT_INBOUND_BATCH" default:"25"`
	// SupportInboundDomain is the forwarding domain whose local part names the tenant slug.
	SupportInboundDomain string `envconfig:"SUPPORT_INBOUND_DOMAIN" default:"support.codevertexafrica.com"`
	// SupportPlatformAddress is the platform tenant's own support mailbox.
	SupportPlatformAddress    string        `envconfig:"SUPPORT_PLATFORM_ADDRESS" default:"support@codevertexafrica.com"`
	SupportPlatformTenantSlug string        `envconfig:"SUPPORT_PLATFORM_TENANT_SLUG" default:"codevertex"`
	SupportInboundDedupeTTL   time.Duration `envconfig:"SUPPORT_INBOUND_DEDUPE_TTL" default:"336h"`

	// Mail retention job. Trash and Junk are expunged by Stalwart itself; this
	// job purges Drafts idle for MailDraftsRetention (owner decision
	// 2026-11-30: 30 days). 0 turns it off. It needs Redis for its lease and
	// stays off, with a log line, when REDIS_ADDR is unset.
	MailDraftsRetention   time.Duration `envconfig:"MAIL_DRAFTS_RETENTION" default:"720h"`
	MailRetentionInterval time.Duration `envconfig:"MAIL_RETENTION_INTERVAL" default:"1h"`

	// The service's own database holds only the webmail admin audit log (Phase 3, 2026-12-01).
	// Both are optional: with no URL, or an unreachable database, every other route and consumer
	// keeps working and the audit routes answer 503. POSTGRES_MIGRATE_URL (direct Postgres,
	// bypassing PgBouncer) is preferred for the advisory-locked migration.
	PostgresURL        string `envconfig:"POSTGRES_URL"`
	PostgresMigrateURL string `envconfig:"POSTGRES_MIGRATE_URL"`

	// Per-plan sending limits (2026-12-01). Each plan's limits come from subscriptions-api
	// (features_json) and become Stalwart throttle rules; nothing here sets a tier. The reconciler
	// needs SUBSCRIPTION_BASE_URL, INTERNAL_SERVICE_KEY and STALWART_SCHEMA=v1, and stays off with
	// a log line otherwise. The SEND_LIMIT_DEFAULT_* values are the platform floor for every other
	// signed-in sender (0 turns that window off); SEND_LIMIT_EXEMPT lists platform senders the floor
	// never applies to (transactional no-reply, the support desk).
	SendLimitsEnabled                bool          `envconfig:"SEND_LIMITS_ENABLED" default:"true"`
	SendLimitsInterval               time.Duration `envconfig:"SEND_LIMITS_INTERVAL" default:"15m"`
	SendLimitDefaultPerMinute        int           `envconfig:"SEND_LIMIT_DEFAULT_PER_MINUTE" default:"20"`
	SendLimitDefaultPerHour          int           `envconfig:"SEND_LIMIT_DEFAULT_PER_HOUR" default:"200"`
	SendLimitDefaultPerDay           int           `envconfig:"SEND_LIMIT_DEFAULT_PER_DAY" default:"1000"`
	SendLimitDefaultRecipientsPerDay int           `envconfig:"SEND_LIMIT_DEFAULT_RECIPIENTS_PER_DAY" default:"2000"`
	SendLimitExempt                  string        `envconfig:"SEND_LIMIT_EXEMPT" default:"no-reply@codevertexafrica.com,support@codevertexafrica.com"`
}

// SendLimitExemptList splits SendLimitExempt into trimmed, non-empty entries.
func (c *Config) SendLimitExemptList() []string {
	var out []string
	for _, a := range strings.Split(c.SendLimitExempt, ",") {
		if a = strings.TrimSpace(a); a != "" {
			out = append(out, a)
		}
	}
	return out
}

// SupportAccounts splits SupportInboundAccounts into trimmed, lower-cased, de-duplicated addresses.
func (c *Config) SupportAccounts() []string {
	seen := map[string]bool{}
	var out []string
	for _, a := range strings.Split(c.SupportInboundAccounts, ",") {
		a = strings.ToLower(strings.TrimSpace(a))
		if a == "" || !strings.Contains(a, "@") || seen[a] {
			continue
		}
		seen[a] = true
		out = append(out, a)
	}
	return out
}

// Load reads config from the environment (and a local .env in dev).
func Load() (*Config, error) {
	_ = godotenv.Load()

	var cfg Config
	if err := envconfig.Process("", &cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}
