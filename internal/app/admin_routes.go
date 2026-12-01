package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/mail"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/modules/adminaudit"
	"github.com/bengobox/email-provisioner/internal/modules/setuplink"
)

// Routes behind the webmail admin console (mail-ui /admin, Phase 3 of the 2026-11-30 mail plan).
// mail-ui decides who may act on which mailbox before it calls these; they sit under /internal,
// so only a holder of INTERNAL_SERVICE_KEY reaches them.

const (
	auditBodyLimit   = 16 * 1024
	auditDefaultPage = 50
	auditMaxPage     = 200
)

// adminMailboxes is the part of the Stalwart client the admin routes use.
type adminMailboxes interface {
	MailboxExists(ctx context.Context, email string) (bool, error)
	SuspendMailbox(ctx context.Context, email string) error
	ReactivateMailbox(ctx context.Context, email string) (string, error)
}

// setupLinkSender mails a "choose your password" link.
type setupLinkSender interface {
	Configured() bool
	Send(ctx context.Context, mailbox, notifyEmail string, kind setuplink.Kind) error
}

type adminDeps struct {
	log       *zap.Logger
	audit     *adminaudit.Holder
	mailboxes adminMailboxes
	links     setupLinkSender
}

func mountAdmin(ir chi.Router, d adminDeps) {
	ir.Post("/admin-audit", d.writeAudit)
	ir.Get("/admin-audit", d.listAudit)
	ir.Post("/mailboxes/{email}/suspend", d.suspend)
	ir.Post("/mailboxes/{email}/reactivate", d.reactivate)
	ir.Post("/mailboxes/{email}/reset-password", d.resetPassword)
}

type auditInput struct {
	Actor      string         `json:"actor"`
	TenantID   string         `json:"tenant_id"`
	TenantSlug string         `json:"tenant_slug"`
	Action     string         `json:"action"`
	Target     string         `json:"target"`
	Result     string         `json:"result"`
	Metadata   map[string]any `json:"metadata"`
}

// validate trims the input and returns a problem, or "".
func (in *auditInput) validate() string {
	in.Actor = strings.ToLower(strings.TrimSpace(in.Actor))
	in.TenantID = strings.TrimSpace(in.TenantID)
	in.TenantSlug = strings.TrimSpace(in.TenantSlug)
	in.Action = strings.TrimSpace(in.Action)
	in.Target = strings.TrimSpace(in.Target)
	switch {
	case in.Actor == "" || in.Action == "" || in.Result == "":
		return "actor, action and result are required"
	case !adminaudit.ValidResult(in.Result):
		return "result must be ok, denied or failed"
	case utf8.RuneCountInString(in.Actor) > adminaudit.MaxActorLen,
		utf8.RuneCountInString(in.TenantID) > adminaudit.MaxTenantIDLen,
		utf8.RuneCountInString(in.TenantSlug) > adminaudit.MaxTenantSlugLen,
		utf8.RuneCountInString(in.Action) > adminaudit.MaxActionLen,
		utf8.RuneCountInString(in.Target) > adminaudit.MaxTargetLen:
		return "a field is longer than allowed"
	}
	if len(in.Metadata) > 0 {
		raw, err := json.Marshal(in.Metadata)
		if err != nil || len(raw) > adminaudit.MaxMetadataBytes {
			return "metadata is too large"
		}
	}
	return ""
}

func (d adminDeps) writeAudit(w http.ResponseWriter, r *http.Request) {
	store := d.audit.Get()
	if store == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": adminaudit.ErrNotReady.Error()})
		return
	}
	var in auditInput
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, auditBodyLimit)).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid body"})
		return
	}
	if problem := in.validate(); problem != "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": problem})
		return
	}
	id, err := store.Create(r.Context(), adminaudit.Entry{
		Actor: in.Actor, TenantID: in.TenantID, TenantSlug: in.TenantSlug,
		Action: in.Action, Target: in.Target, Result: in.Result, Metadata: in.Metadata,
	})
	if err != nil {
		d.log.Error("write admin audit entry failed", zap.String("action", in.Action), zap.String("target", in.Target), zap.Error(err))
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "audit entry not stored"})
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"id": id})
}

func (d adminDeps) listAudit(w http.ResponseWriter, r *http.Request) {
	store := d.audit.Get()
	if store == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": adminaudit.ErrNotReady.Error()})
		return
	}
	q := r.URL.Query()
	tenantID := strings.TrimSpace(q.Get("tenant_id"))
	all := q.Get("scope") == "all"
	// Exactly one of the two, so a missing tenant can never quietly mean every tenant.
	if (tenantID == "") == !all {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "pass exactly one of tenant_id or scope=all"})
		return
	}
	limit := auditDefaultPage
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be a positive number"})
			return
		}
		limit = min(n, auditMaxPage)
	}
	var before time.Time
	if v := q.Get("before"); v != "" {
		t, err := time.Parse(time.RFC3339Nano, v)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "before must be an RFC 3339 time"})
			return
		}
		before = t
	}
	entries, err := store.List(r.Context(), adminaudit.ListQuery{TenantID: tenantID, AllTenants: all, Before: before, Limit: limit})
	if err != nil {
		d.log.Error("list admin audit entries failed", zap.Error(err))
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "audit log could not be read"})
		return
	}
	next := ""
	if len(entries) == limit {
		next = entries[len(entries)-1].CreatedAt.UTC().Format(time.RFC3339Nano)
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries, "next_before": next})
}

// mailboxFromURL reads {email}, lower-cased and trimmed; "" when it is not an address.
func mailboxFromURL(r *http.Request) string {
	email := strings.ToLower(strings.TrimSpace(chi.URLParam(r, "email")))
	local, domain, ok := strings.Cut(email, "@")
	if !ok || local == "" || domain == "" || strings.Contains(domain, "@") {
		return ""
	}
	return email
}

// requireMailbox answers 400/404/502 and returns false unless the mailbox exists.
func (d adminDeps) requireMailbox(w http.ResponseWriter, r *http.Request) (string, bool) {
	email := mailboxFromURL(r)
	if email == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "a valid mailbox address is required"})
		return "", false
	}
	exists, err := d.mailboxes.MailboxExists(r.Context(), email)
	if err != nil {
		d.log.Error("mailbox existence check failed", zap.String("email", email), zap.Error(err))
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "mail server lookup failed"})
		return "", false
	}
	if !exists {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no mailbox with that address"})
		return "", false
	}
	return email, true
}

type notifyInput struct {
	NotifyEmail string `json:"notify_email"`
}

// readNotify decodes an optional {notify_email}; an empty body is fine.
func readNotify(w http.ResponseWriter, r *http.Request) (string, error) {
	var in notifyInput
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&in); err != nil && !errors.Is(err, io.EOF) {
		return "", errors.New("invalid body")
	}
	addr := strings.ToLower(strings.TrimSpace(in.NotifyEmail))
	if addr == "" {
		return "", nil
	}
	parsed, err := mail.ParseAddress(addr)
	if err != nil || parsed.Address != addr {
		return "", errors.New("notify_email is not a valid address")
	}
	return addr, nil
}

func (d adminDeps) suspend(w http.ResponseWriter, r *http.Request) {
	email, ok := d.requireMailbox(w, r)
	if !ok {
		return
	}
	if err := d.mailboxes.SuspendMailbox(r.Context(), email); err != nil {
		d.log.Error("admin suspend failed", zap.String("email", email), zap.Error(err))
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "the mail server refused the suspension"})
		return
	}
	d.log.Info("mailbox suspended by an admin", zap.String("email", email))
	w.WriteHeader(http.StatusNoContent)
}

func (d adminDeps) reactivate(w http.ResponseWriter, r *http.Request) {
	notify, err := readNotify(w, r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	email, ok := d.requireMailbox(w, r)
	if !ok {
		return
	}
	if notify == email {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "send the link to an address other than the mailbox itself"})
		return
	}
	if _, err := d.mailboxes.ReactivateMailbox(r.Context(), email); err != nil {
		d.log.Error("admin reactivate failed", zap.String("email", email), zap.Error(err))
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "the mail server refused the reactivation"})
		return
	}
	sent := false
	if notify != "" {
		if err := d.links.Send(r.Context(), email, notify, setuplink.Reactivated); err != nil {
			d.log.Error("reactivated, but the setup link was not sent", zap.String("email", email), zap.Error(err))
		} else {
			sent = true
		}
	}
	d.log.Info("mailbox reactivated by an admin", zap.String("email", email), zap.Bool("link_sent", sent))
	writeJSON(w, http.StatusOK, map[string]any{"reactivated": true, "link_sent": sent})
}

func (d adminDeps) resetPassword(w http.ResponseWriter, r *http.Request) {
	notify, err := readNotify(w, r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if notify == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "notify_email is required"})
		return
	}
	// A reset without a link would lock the owner out, so refuse before touching anything.
	if !d.links.Configured() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "setup links are not configured on this server"})
		return
	}
	email, ok := d.requireMailbox(w, r)
	if !ok {
		return
	}
	if notify == email {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "send the link to an address other than the mailbox itself"})
		return
	}
	// A fresh random secret nobody sees; the owner picks the real password through the link.
	if _, err := d.mailboxes.ReactivateMailbox(r.Context(), email); err != nil {
		d.log.Error("admin password reset failed", zap.String("email", email), zap.Error(err))
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "the mail server refused the password reset"})
		return
	}
	if err := d.links.Send(r.Context(), email, notify, setuplink.Reset); err != nil {
		d.log.Error("password reset, but the setup link was not sent", zap.String("email", email), zap.String("notify_email", notify), zap.Error(err))
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "the password was reset but the link could not be sent; reset again to send a new link"})
		return
	}
	d.log.Info("mailbox password reset by an admin", zap.String("email", email))
	writeJSON(w, http.StatusOK, map[string]any{"link_sent": true})
}
