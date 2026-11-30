# email-provisioner

email-provisioner is the platform's only client of the Stalwart mail server. It holds the Stalwart admin login, so no other service talks to Stalwart directly. It has no database.

It does three jobs:

1. It turns subscriptions-api's `email.license.*` events and auth-api's `auth.user.deactivated` into Stalwart mailbox changes (create, quota, suspend, archive).
2. It serves a few `/internal/*` routes for other services (domains, accounts, usage, queue depth, the delivery webhook).
3. It reads the support mailboxes and publishes `email.inbound.support` for ticketing-api (off unless configured).

## Internal routes and the service key

Every `/internal/*` route requires the header `X-API-Key` equal to `INTERNAL_SERVICE_KEY`, checked with `httpware.ValidServiceKey`. When `INTERNAL_SERVICE_KEY` is empty the routes refuse every call with 401 and the service logs that at startup. It never opens the routes.

| Route | Caller | Purpose |
| --- | --- | --- |
| `GET /internal/mail-stats` | auth-api monitoring | outbound queue depth |
| `POST /internal/domains` | subscriptions-api | create a Stalwart domain, returns the DKIM selector and zone file |
| `GET /internal/domains/{domain}/usage-summary` | subscriptions-api | real per-mailbox storage use |
| `POST /internal/accounts` | operators, setup scripts | create a mailbox outside the license flow |
| `PUT /internal/delivery-webhook` | notifications-api | create or update Stalwart's bounce webhook |
| `GET /internal/mailboxes/{email}` | subscriptions-api | whether Stalwart already has this address; licence assignment refuses an existing one |
| `DELETE /internal/mailboxes/{email}` | platform admin flows | permanently delete a mailbox |

Each caller must send the same `INTERNAL_SERVICE_KEY` that this service holds (Kubernetes Secret `email-provisioner-env`).

`POST /internal/accounts` takes `{"email": "...", "name": "...", "quota_mb": 0}`. It uses the same create path as a license assignment and is idempotent: an existing mailbox answers 200 with `"created": false`, a new one 201 with `"created": true`. The generated password is never returned. The support reader reads mail with the admin login, and anyone who needs to sign in to the mailbox resets its password from mail-ui.

## Support inbound reader

The reader polls each mailbox in `SUPPORT_INBOUND_ACCOUNTS` for unseen inbox messages every `SUPPORT_INBOUND_INTERVAL`. A Redis lease (`cache.RunExclusive`) keeps it on one pod at a time. For each message it:

1. checks the Message-ID against Redis; a message that was already published is only marked seen;
2. skips automatic mail and marks it seen: `Auto-Submitted` other than `no`, `X-Autoreply`, `X-Autorespond`, `Precedence` bulk, junk, list or auto_reply, delivery status reports (`multipart/report; report-type=delivery-status`, a MAILER-DAEMON sender or a null return path), Stalwart's spam verdict (`X-Spam-Status: Yes` or the `$junk` keyword), no-reply senders, and senders on the forwarding domain itself;
3. finds the tenant from the address the message was delivered to (`Delivered-To`, `X-Original-To`, then To and Cc): `<slug>@support.codevertexafrica.com` names the tenant, and `support@codevertexafrica.com` is the platform tenant. A message with no tenant is marked seen and left in the mailbox;
4. copies up to 10 attachments of at most 20 MB each to the private bucket through `httpware/objectstore`. Inline images with a content id stay part of the HTML. Keys look like `support-inbound/<tenant slug or "platform">/inbound-mail/<message key>/<nn-filename>`, where the message key is a hash of the Message-ID. objectstore puts the media type segment after the owner, which is why `inbound-mail` sits there;
5. sanitises the HTML with `httpware/richtext.Sanitize`, cuts text and HTML at 256 KB each, and publishes the event;
6. records the Message-ID in Redis and marks the message `$seen`.

A temporary failure (Stalwart, Redis, storage or NATS) leaves the message unseen so the next tick tries again. An attachment that fails five ticks in a row is left out so it cannot block the message. Malware is already refused at SMTP time by the ClamAV milter, so the reader does not scan again.

The reader stays off, with an error in the log and no startup failure, when `SUPPORT_INBOUND_ACCOUNTS` is empty, when `REDIS_ADDR` is missing, or when object storage (`OBJECT_STORAGE_*`, or `MEDIA_ROOT` in development) is not configured.

### Event

Subject `email.inbound.support`, published with JetStream and the shared event headers. The event id is derived from the Message-ID, so JetStream's duplicate window also drops a repeat. The subject lands in the `subscription` stream, whose `email.>` wildcard already covers it. Consumers bind to that stream with a filter on `email.inbound.support`.

The envelope carries `tenant_slug` (the tenant's slug, or the platform slug). `tenant_id` is the zero UUID because this service has no tenant lookup. The payload:

```json
{
  "message_id": "abc@mail.example.com",
  "in_reply_to": "",
  "references": [],
  "from_email": "jane@example.com",
  "from_name": "Jane",
  "to": ["help@acme.example"],
  "cc": [],
  "recipient": "acme@support.codevertexafrica.com",
  "subject": "My order",
  "text": "...",
  "html": "<p>...</p>",
  "received_at": "2026-11-17T08:00:00Z",
  "attachments": [{"key": "support-inbound/acme/inbound-mail/.../01-invoice.pdf", "filename": "invoice.pdf", "content_type": "application/pdf", "size": 1234}]
}
```

### Catch-all

The reader does not depend on a Stalwart catch-all setting. Point the forwarding domain at one ingest mailbox (a Stalwart routing rule or alias that sends `*@support.codevertexafrica.com` there) and list that mailbox in `SUPPORT_INBOUND_ACCOUNTS`. The tenant still comes from the delivered-to address. The exact Stalwart property for a domain catch-all is not confirmed yet and must be checked against the live `GET /api/schema` before anyone sets it.

## Mail retention job

Trash and Junk are expunged by Stalwart itself: `x:DataRetention.expungeTrashAfter` is 24 hours and runs hourly at minute 15 (set 2026-12-01; the setting covers both folders). Stalwart has no setting for Drafts, so this service purges drafts that have not been saved for `MAIL_DRAFTS_RETENTION` (default 30 days).

The job runs every `MAIL_RETENTION_INTERVAL` with up to 10% jitter, under a Redis lease so only one pod runs it. Each account gets a 2-minute timeout and at most 25 batches of 200 messages per run. After 3 consecutive failing accounts the run stops and logs an error, so a down mail server is not hammered. It stays off, with a log line, when `MAIL_DRAFTS_RETENTION` is 0 or Redis is missing.

Tenant-level overrides are not built yet: they need the tenant mail policy store planned for the admin console (Phase 3 of `.claude/plans/codevertex-mail-market-ready-2026-11-30.md`).

## Configuration

| Variable | Default | Notes |
| --- | --- | --- |
| `EVENTS_NATS_URL` | required | |
| `STALWART_ADMIN_URL`, `STALWART_ADMIN_PASSWORD` | required | |
| `STALWART_ADMIN_USER` | `admin` | |
| `INTERNAL_SERVICE_KEY` | empty | empty refuses every `/internal` call |
| `REDIS_ADDR`, `REDIS_PASSWORD` | empty | needed by the support reader and the retention job (one shared client) |
| `MAIL_DRAFTS_RETENTION` | `720h` | drafts idle this long are purged; `0` turns the job off |
| `MAIL_RETENTION_INTERVAL` | `1h` | time between retention runs |
| `SUPPORT_INBOUND_ACCOUNTS` | empty | comma list of mailboxes; empty keeps the reader off |
| `SUPPORT_INBOUND_INTERVAL` | `30s` | clamped to 10s to 10m |
| `SUPPORT_INBOUND_BATCH` | `25` | messages per mailbox per tick, at most 100 |
| `SUPPORT_INBOUND_DOMAIN` | `support.codevertexafrica.com` | forwarding domain |
| `SUPPORT_PLATFORM_ADDRESS` | `support@codevertexafrica.com` | platform tenant mailbox |
| `SUPPORT_PLATFORM_TENANT_SLUG` | `codevertex` | |
| `SUPPORT_INBOUND_DEDUPE_TTL` | `336h` | how long a published Message-ID is remembered |
| `OBJECT_STORAGE_*` | empty | read by httpware/objectstore |

Every Stalwart admin call has a 20-second timeout.

No setting here may ever be `required:"true"` except the three that always were. A required field once crash-looped this service in production.
