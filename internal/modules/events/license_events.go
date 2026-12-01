// Package events wires email-provisioner's NATS consumers. Per plan Part 3E,
// this service is a deliberately dumb bridge: it only ever consumes
// email.license.* (published by subscriptions-api) and auth.user.deactivated
// (published by auth-api), and only ever calls Stalwart's REST API in response.
// All licensing/billing business logic stays in subscriptions-api.
package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	sharedevents "github.com/Bengo-Hub/shared-events"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/modules/setuplink"
	"github.com/bengobox/email-provisioner/internal/platform/backoff"
	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// Licence consumer retry policy. licenseMaxDeliver must match the durable's MaxDeliver: on that
// delivery a failure is dead-lettered and acked instead of handed back to JetStream, which would
// otherwise drop it silently. The consumer options themselves (AckWait, DeliverNew, MaxDeliver) are
// left as they were: nats.go refuses to bind to an existing durable whose config differs, and the
// subscribe helper treats that as non-retryable, which would leave the consumer silently dead.
const (
	licenseMaxDeliver = 5
	// licenseHandleTimeout bounds one delivery. Stalwart calls have their own 20 s HTTP timeout,
	// and assigning a mailbox makes a few of them.
	licenseHandleTimeout = 60 * time.Second
	// licenseHeartbeat keeps the message in progress while a slow delivery runs, since the
	// handle timeout is longer than the durable's 30 s AckWait.
	licenseHeartbeat = 10 * time.Second
	licenseRetryBase = 10 * time.Second
	licenseRetryCap  = 5 * time.Minute
	// licenseDeadLetterSubject is deliberately outside email.license.>: the subscription stream
	// stores email.>, so a dead letter there would be redelivered to this very consumer. Stored
	// in that stream, it stays visible for replay.
	licenseDeadLetterSubject = "email.deadletter.license"
	// userDeactivatedTimeout bounds the lockout of a deactivated user's mailbox.
	userDeactivatedTimeout = 30 * time.Second
)

// mailboxAPI is the part of the Stalwart client the event handler uses.
type mailboxAPI interface {
	CreateMailbox(ctx context.Context, spec stalwart.MailboxSpec) (string, error)
	UpdateQuota(ctx context.Context, email string, quotaBytes int64) error
	SuspendMailbox(ctx context.Context, email string) error
	ReactivateMailbox(ctx context.Context, email string) (string, error)
	ArchiveMailbox(ctx context.Context, email string) error
	SendSystemEmail(ctx context.Context, fromEmail, toEmail, subject, textBody string) error
}

// jsMessage is the part of a JetStream message the licence consumer acks through. *nats.Msg
// satisfies it; tests use a fake.
type jsMessage interface {
	Ack(opts ...nats.AckOpt) error
	NakWithDelay(delay time.Duration, opts ...nats.AckOpt) error
	InProgress(opts ...nats.AckOpt) error
	Metadata() (*nats.MsgMetadata, error)
}

// Handler dispatches email.license.* and auth.user.deactivated events to the
// Stalwart client, and publishes email.mailbox.* outbound events for others
// to react to (plan Part 3E). email-provisioner owns no database, so these
// are plain at-least-once NATS publishes, not the transactional outbox
// pattern the DB-backed services use — there's no local transaction to tie
// them to.
type Handler struct {
	log      *zap.Logger
	stalwart mailboxAPI
	// publish sends a core NATS message; set by Subscribe from the connection.
	publish func(subject string, data []byte) error

	// Credential-delivery config — see config.go's ProvisioningTokenSecret
	// comment for why a signed link, not a raw password, is what gets sent.
	tokenSecret   string
	mailUIBaseURL string
	fromEmail     string

	// sendLimits is told when a licence event may have moved a mailbox between sending-limit tiers.
	// Notify never blocks; the reconcile runs on its own goroutine, so it can never hold up an ack.
	sendLimits interface{ Notify() }
}

// SetSendLimitsNotifier wires the sending-limits reconciler (nil leaves it off).
func (h *Handler) SetSendLimitsNotifier(n interface{ Notify() }) { h.sendLimits = n }

// sendLimitEvents are the licence events after which a mailbox's tier may differ.
var sendLimitEvents = map[string]bool{
	"license.assigned": true, "license.upgraded": true, "license.downgraded": true, "license.unassigned": true,
	"license.suspended": true, "license.reactivated": true, "license.expired": true,
}

// notifySendLimits asks for a reconcile after a successfully handled licence event.
func (h *Handler) notifySendLimits(eventType string) {
	if h.sendLimits != nil && sendLimitEvents[strings.ToLower(eventType)] {
		h.sendLimits.Notify()
	}
}

// New builds the event handler. tokenSecret/mailUIBaseURL/fromEmail wire the
// credential-delivery flow (plan §13.2's flagged gap) — a freshly
// provisioned mailbox's owner gets a signed "choose your password" link,
// never the Stalwart-generated random initial secret itself.
func New(log *zap.Logger, stalwartClient *stalwart.Client, tokenSecret, mailUIBaseURL, fromEmail string) *Handler {
	return &Handler{
		log:           log,
		stalwart:      stalwartClient,
		tokenSecret:   tokenSecret,
		mailUIBaseURL: mailUIBaseURL,
		fromEmail:     fromEmail,
	}
}

// Subscribe registers all subscriptions on the given NATS connection.
//
// email.license.> is published by subscriptions-api's transactional outbox
// via JetStream (subject-owning stream: "subscription", see that service's
// internal/platform/events/nats.go RequiredSubjects) — a durable JetStream
// queue consumer is required here, not core QueueSubscribe, or a redelivery
// after a lost ack (or this pod being down when the event was published)
// silently loses the event forever instead of retrying. auth.user.deactivated
// stays on core QueueSubscribe: it's published as a plain core NATS message
// by auth-api, not through any outbox/stream.
func (h *Handler) Subscribe(conn *nats.Conn, js nats.JetStreamContext) error {
	if conn != nil {
		h.publish = conn.Publish
	}

	const licenseDurable = "mail-license-events"
	sharedevents.SubscribeQueueWithRebind(
		h.log,
		js,
		"subscription", // stream that owns email.> per subscriptions-api's RequiredSubjects
		"email.license.>",
		licenseDurable,
		func(msg *nats.Msg) { h.onLicenseMsg(msg, msg.Data) },
		nats.Durable(licenseDurable),
		nats.AckExplicit(),
		nats.DeliverNew(),
		nats.MaxDeliver(licenseMaxDeliver),
		nats.AckWait(30*time.Second),
		nats.ManualAck(),
	)

	if _, err := sharedevents.QueueSubscribe(h.log, conn, "auth.user.deactivated", "mail-user-deactivated", h.handleUserDeactivated); err != nil {
		return err
	}
	return nil
}

// publishMailboxEvent emits an email.mailbox.* event. Best-effort: a failed
// publish is logged, never fatal to the caller's own Stalwart operation,
// which has already succeeded or failed on its own terms by this point.
func (h *Handler) publishMailboxEvent(eventType string, tenantID uuid.UUID, email string, extra map[string]any) {
	if h.publish == nil {
		return
	}
	payload := map[string]any{"email": email}
	for k, v := range extra {
		payload[k] = v
	}
	ev := sharedevents.NewEvent(eventType, "email", uuid.New(), tenantID, payload)
	data, err := ev.ToJSON()
	if err != nil {
		h.log.Error("marshal outbound mailbox event failed", zap.String("event_type", eventType), zap.Error(err))
		return
	}
	if err := h.publish(eventType, data); err != nil {
		h.log.Error("publish outbound mailbox event failed", zap.String("event_type", eventType), zap.Error(err))
	}
}

// licensePayload is the subset of EmailLicense/EmailPlan fields email-provisioner
// needs from the event payload — subscriptions-api denormalizes these at
// publish time so this service never needs to call back for them synchronously.
type licensePayload struct {
	Email               string `json:"assigned_to_email"`
	Domain              string `json:"domain"`
	StorageQuotaGB      int    `json:"storage_quota_gb"`
	SuspendReason       string `json:"suspend_reason"`
	MaxSendsPerDay      int    `json:"max_sends_per_day"`
	MaxSendsPerHour     int    `json:"max_sends_per_hour"`
	MaxSendsPerMinute   int    `json:"max_sends_per_minute"`
	MaxRecipientsPerDay int    `json:"max_recipients_per_day"`
	// NotifyEmail is the tenant admin's own already-reachable address,
	// captured at assign time (subscriptions-api's email_handler.go, stored
	// in EmailLicense.metadata) — deliberately NOT the new mailbox address
	// itself, which its owner can't read yet.
	NotifyEmail string `json:"notify_email"`
}

// onLicenseMsg handles one delivery of an email.license.* message. Success and an undecodable
// payload are acked. A failed Stalwart call is handed back with an exponentially growing, jittered
// delay; on the last allowed delivery it is dead-lettered with its reason, logged as an error and
// acked, so a failure is never lost silently and never retried in a tight loop.
func (h *Handler) onLicenseMsg(m jsMessage, data []byte) {
	ev, err := sharedevents.FromJSON(data)
	if err != nil {
		// Retrying cannot fix a malformed payload.
		h.log.Error("decode email.license event failed, dropping it", zap.Error(err))
		h.ack(m)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), licenseHandleTimeout)
	stopHeartbeat := heartbeat(ctx, m, licenseHeartbeat)
	err = h.handleLicenseEvent(ctx, ev)
	stopHeartbeat()
	cancel()
	if err == nil {
		h.ack(m)
		h.notifySendLimits(ev.EventType)
		return
	}

	attempt := 1
	if md, mdErr := m.Metadata(); mdErr == nil && md.NumDelivered > 0 {
		attempt = int(md.NumDelivered)
	} else if mdErr != nil {
		h.log.Warn("email.license message metadata unavailable, treating as first delivery", zap.Error(mdErr))
	}
	log := h.log.With(zap.String("event_id", ev.ID.String()), zap.String("event_type", ev.EventType),
		zap.Int("attempt", attempt), zap.Int("max_attempts", licenseMaxDeliver), zap.Error(err))

	if attempt >= licenseMaxDeliver {
		log.Error("email.license event failed on its last attempt, dead-lettering it",
			zap.String("dead_letter_subject", licenseDeadLetterSubject))
		h.deadLetterLicense(ev, attempt, err)
		h.ack(m)
		// The licence itself changed in subscriptions-api even though the mailbox call failed, and
		// the limits come from there, so the tiers still follow it.
		h.notifySendLimits(ev.EventType)
		return
	}

	delay := backoff.Delay(attempt, licenseRetryBase, licenseRetryCap)
	log.Warn("email.license event failed, retrying later", zap.Duration("retry_in", delay))
	if nakErr := m.NakWithDelay(delay); nakErr != nil {
		// AckWait then redelivers it, which is still spaced out.
		log.Warn("nak email.license event failed", zap.NamedError("nak_error", nakErr))
	}
}

func (h *Handler) ack(m jsMessage) {
	if err := m.Ack(); err != nil {
		h.log.Warn("ack email.license event failed", zap.Error(err))
	}
}

// heartbeat marks the message in progress every interval until the returned stop is called or
// ctx ends, so JetStream does not redeliver a delivery that is still running.
func heartbeat(ctx context.Context, m jsMessage, interval time.Duration) (stop func()) {
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				_ = m.InProgress()
			}
		}
	}()
	return func() { close(done) }
}

// deadLetterLicense publishes a failed licence event with its reason for an operator to inspect
// and replay. An assign that never provisioned also emits email.mailbox.provision_failed, the
// signal it used to send on every failure before retries existed.
func (h *Handler) deadLetterLicense(ev *sharedevents.Event, attempts int, cause error) {
	email, _ := ev.Payload["assigned_to_email"].(string)
	original, _ := ev.ToJSON()
	h.publishMailboxEvent(licenseDeadLetterSubject, ev.TenantID, email, map[string]any{
		"original_event_id":   ev.ID.String(),
		"original_event_type": ev.EventType,
		"attempts":            attempts,
		"error":               cause.Error(),
		"original_event":      string(original),
	})
	if strings.EqualFold(ev.EventType, "license.assigned") && email != "" {
		h.publishMailboxEvent("email.mailbox.provision_failed", ev.TenantID, email, map[string]any{
			"error":    cause.Error(),
			"attempts": attempts,
		})
	}
}

// handleLicenseEvent applies one licence event to Stalwart. A returned error is retryable; events
// that can never succeed (no mailbox address, unknown type) are logged and return nil.
func (h *Handler) handleLicenseEvent(ctx context.Context, ev *sharedevents.Event) error {
	var p licensePayload
	if b, err := json.Marshal(ev.Payload); err == nil {
		_ = json.Unmarshal(b, &p)
	}

	if p.Email == "" {
		h.log.Warn("email.license event missing assigned_to_email, skipping",
			zap.String("event_type", ev.EventType), zap.String("event_id", ev.ID.String()))
		return nil
	}

	// Lower-cased because subscriptions-api published manual assigns as
	// "license.ASSIGNED" until 2026-11-30, which this switch silently ignored.
	switch strings.ToLower(ev.EventType) {
	case "license.assigned":
		spec := stalwart.MailboxSpec{
			Email:               p.Email,
			Domain:              p.Domain,
			QuotaBytes:          int64(p.StorageQuotaGB) * 1024 * 1024 * 1024,
			MaxSendsPerDay:      p.MaxSendsPerDay,
			MaxSendsPerHour:     p.MaxSendsPerHour,
			MaxSendsPerMinute:   p.MaxSendsPerMinute,
			MaxRecipientsPerDay: p.MaxRecipientsPerDay,
		}
		secret, err := h.stalwart.CreateMailbox(ctx, spec)
		if err != nil {
			return fmt.Errorf("provision mailbox %s: %w", p.Email, err)
		}
		if secret == "" {
			h.log.Info("mailbox already provisioned, skipping", zap.String("email", p.Email))
			return nil
		}
		// The initial secret is intentionally NOT included in this event's
		// payload — NATS events are at-least-once and can be replayed/logged
		// by more than one consumer, which is the wrong exposure surface for
		// a raw credential. Delivering it to the end user is handled below
		// instead, via a signed one-time "choose your password" link — the
		// user picks their own password, so the random secret Stalwart just
		// generated is never revealed to anyone at all.
		h.publishMailboxEvent("email.mailbox.provisioned", ev.TenantID, p.Email, nil)
		h.log.Info("mailbox provisioned", zap.String("email", p.Email))

		if p.NotifyEmail != "" {
			h.sendSetupNotification(ctx, ev.TenantID, p.Email, p.NotifyEmail, false)
		} else {
			h.log.Warn("mailbox provisioned with no notify_email — no setup link sent, owner has no known password yet",
				zap.String("email", p.Email))
		}

	case "license.upgraded":
		if err := h.stalwart.UpdateQuota(ctx, p.Email, int64(p.StorageQuotaGB)*1024*1024*1024); err != nil {
			return fmt.Errorf("upgrade mailbox quota %s: %w", p.Email, err)
		}

	case "license.unassigned":
		if err := h.stalwart.SuspendMailbox(ctx, p.Email); err != nil {
			return fmt.Errorf("disable mailbox %s on unassign: %w", p.Email, err)
		}

	case "license.suspended":
		if err := h.stalwart.SuspendMailbox(ctx, p.Email); err != nil {
			return fmt.Errorf("suspend mailbox %s (reason %q): %w", p.Email, p.SuspendReason, err)
		}
		h.log.Info("mailbox suspended", zap.String("email", p.Email), zap.String("reason", p.SuspendReason))

	case "license.reactivated":
		// Published by subscriptions-api when a suspended licence is paid (renewal) or lifted
		// (unsuspend). Suspension cleared the credentials, so reactivating sets a fresh random
		// secret nobody sees; the owner chooses a new password through the signed setup link.
		if _, err := h.stalwart.ReactivateMailbox(ctx, p.Email); err != nil {
			if isNoMailbox(err) {
				// Nothing on the mail server to reactivate; retrying cannot change that.
				h.log.Error("license.reactivated for an address with no mailbox; assign the licence again to provision it",
					zap.String("event_id", ev.ID.String()), zap.String("email", p.Email), zap.Error(err))
				return nil
			}
			return fmt.Errorf("reactivate mailbox %s: %w", p.Email, err)
		}
		h.publishMailboxEvent("email.mailbox.reactivated", ev.TenantID, p.Email, nil)
		h.log.Info("mailbox reactivated", zap.String("email", p.Email))
		if p.NotifyEmail != "" {
			h.sendSetupNotification(ctx, ev.TenantID, p.Email, p.NotifyEmail, true)
		} else {
			h.log.Warn("mailbox reactivated with no notify_email; no password link sent, set the password from the admin console",
				zap.String("email", p.Email))
		}

	case "license.expired":
		if err := h.stalwart.ArchiveMailbox(ctx, p.Email); err != nil {
			return fmt.Errorf("archive mailbox %s on expiry: %w", p.Email, err)
		}

	default:
		h.log.Debug("unhandled email.license event type", zap.String("event_type", ev.EventType))
	}
	return nil
}

// setupLinks is the shared setup-link sender built from this handler's config.
func (h *Handler) setupLinks() setuplink.Sender {
	return setuplink.Sender{Secret: h.tokenSecret, BaseURL: h.mailUIBaseURL, From: h.fromEmail, Mail: h.stalwart}
}

// sendSetupNotification delivers a signed, time-limited "choose your
// password" link for a freshly provisioned mailbox to its owner's existing,
// already-reachable contact address. Best-effort: a delivery failure here
// doesn't unwind the mailbox that was already successfully created — it's
// logged so it can be re-sent manually, matching this bridge's existing
// error-handling style elsewhere in this file.
func (h *Handler) sendSetupNotification(ctx context.Context, tenantID uuid.UUID, mailboxEmail, notifyEmail string, reactivated bool) {
	if h.tokenSecret == "" {
		// Additive feature, not yet provisioned in this environment — skip
		// rather than sign a token with an empty/predictable secret. See
		// config.go's ProvisioningTokenSecret comment: this must never be a
		// required field, so this is the expected, safe steady-state until
		// an operator sets the real value.
		h.log.Warn("mailbox provisioned but PROVISIONING_TOKEN_SECRET is not configured — no setup link sent",
			zap.String("mailbox", mailboxEmail))
		return
	}
	kind := setuplink.Created
	if reactivated {
		kind = setuplink.Reactivated
	}
	if err := h.setupLinks().Send(ctx, mailboxEmail, notifyEmail, kind); err != nil {
		h.log.Error("send mailbox setup notification failed",
			zap.String("mailbox", mailboxEmail), zap.String("notify_email", notifyEmail), zap.Error(err))
		h.publishMailboxEvent("email.mailbox.setup_notification_failed", tenantID, mailboxEmail, map[string]any{
			"notify_email": notifyEmail,
			"error":        err.Error(),
		})
		return
	}
	h.log.Info("mailbox setup notification sent", zap.String("mailbox", mailboxEmail), zap.String("notify_email", notifyEmail))
}

// handleUserDeactivated locks a deactivated user's mailbox. auth-api publishes this subject as a
// plain core NATS message (its outbox uses the core NATS adapter, and no stream stores auth.>), so
// there is no redelivery to lean on: a failure is logged as an error for an operator to act on.
func (h *Handler) handleUserDeactivated(msg *nats.Msg) {
	ctx, cancel := context.WithTimeout(context.Background(), userDeactivatedTimeout)
	defer cancel()

	ev, err := sharedevents.FromJSON(msg.Data)
	if err != nil {
		h.log.Error("decode auth.user.deactivated event failed", zap.Error(err))
		return
	}

	email, _ := ev.Payload["email"].(string)
	if email == "" {
		return
	}

	// Security/offboarding lockout — independent of and faster than any
	// billing-driven suspension. No-op if this user never had a mailbox.
	if err := h.stalwart.SuspendMailbox(ctx, email); err != nil {
		if isNoMailbox(err) {
			h.log.Debug("deactivated user has no mailbox", zap.String("email", email))
			return
		}
		h.log.Error("suspend mailbox on user deactivation failed, the mailbox is still active; suspend it by hand",
			zap.String("event_id", ev.ID.String()), zap.String("email", email), zap.Error(err))
		return
	}
	h.log.Info("mailbox suspended on user deactivation", zap.String("email", email))
}

// isNoMailbox reports a Stalwart error meaning the address simply has no mailbox here.
func isNoMailbox(err error) bool {
	return errors.Is(err, stalwart.ErrDomainNotFound) || strings.Contains(err.Error(), "not found in Stalwart")
}
