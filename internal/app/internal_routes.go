package app

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/config"
	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// maxQuotaMB caps the quota a direct account create may ask for (100 GB).
const maxQuotaMB = 100 * 1024

// mountInternal registers the service-to-service routes. Every one of them sits behind
// requireServiceKey. There is no Ingress for this service, but the key is still required so that
// only services holding INTERNAL_SERVICE_KEY can change mail state.
//
// Callers found on 2026-11-17: subscriptions-api (domains, usage summary), notifications-api
// (delivery webhook) and auth-api (mail-stats). No caller of the mailbox delete route exists in
// mail-ui's source today (it deletes through Stalwart directly).
func mountInternal(r chi.Router, cfg *config.Config, log *zap.Logger, sc *stalwart.Client, admin adminDeps) {
	r.Route("/internal", func(ir chi.Router) {
		ir.Use(requireServiceKey(cfg.InternalServiceKey, log))
		mountAdmin(ir, admin)

		// Mail queue depth for auth-api's platform monitoring dashboard.
		ir.Get("/mail-stats", func(w http.ResponseWriter, r *http.Request) {
			stats, err := sc.QueueStats(r.Context())
			if err != nil {
				log.Error("mail-stats query failed", zap.Error(err))
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			writeJSON(w, http.StatusOK, stats)
		})

		// Self-service custom domain onboarding, called by subscriptions-api.
		ir.Post("/domains", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Domain string `json:"domain"`
			}
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil || body.Domain == "" {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "domain is required"})
				return
			}
			domainID, selector, zoneFile, err := sc.CreateDomain(r.Context(), body.Domain)
			if err != nil {
				log.Error("create domain failed", zap.String("domain", body.Domain), zap.Error(err))
				writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, map[string]string{
				"stalwart_domain_id": domainID,
				"dkim_selector":      selector,
				"dns_zone_file":      zoneFile,
			})
		})

		// Direct mailbox create (ticketing Sprint 11), for accounts no license covers, such as the
		// support ingest mailbox. Same CreateMailbox path as license.assigned. The generated password
		// is never returned: the reader uses the admin login, and an owner who needs to sign in
		// resets the password from mail-ui.
		ir.Post("/accounts", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Email   string `json:"email"`
				Name    string `json:"name"`
				QuotaMB int64  `json:"quota_mb"`
			}
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid body"})
				return
			}
			email := strings.ToLower(strings.TrimSpace(body.Email))
			local, domain, ok := strings.Cut(email, "@")
			if !ok || local == "" || domain == "" || strings.Contains(domain, "@") {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "a valid email is required"})
				return
			}
			if body.QuotaMB < 0 || body.QuotaMB > maxQuotaMB {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "quota_mb must be between 0 and 102400"})
				return
			}
			secret, err := sc.CreateMailbox(r.Context(), stalwart.MailboxSpec{
				Email:       email,
				Domain:      domain,
				QuotaBytes:  body.QuotaMB * 1024 * 1024,
				Description: strings.TrimSpace(body.Name),
			})
			if err != nil {
				log.Error("create account failed", zap.String("email", email), zap.Error(err))
				writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
				return
			}
			if secret == "" {
				writeJSON(w, http.StatusOK, map[string]any{"email": email, "created": false})
				return
			}
			log.Info("account created through internal route", zap.String("email", email))
			writeJSON(w, http.StatusCreated, map[string]any{"email": email, "created": true})
		})

		// Delivery feedback webhook, called by notifications-api when a platform admin rotates the
		// signing key. Creates or updates Stalwart's webhook so bounces reach notifications-api.
		ir.Put("/delivery-webhook", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				URL string `json:"url"`
				Key string `json:"key"`
			}
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil || body.URL == "" || body.Key == "" {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "url and key are required"})
				return
			}
			if !strings.HasPrefix(body.URL, cfg.DeliveryWebhookURLPrefix) {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "url is not an allowed webhook target"})
				return
			}
			if err := sc.UpsertDeliveryWebhook(r.Context(), body.URL, body.Key); err != nil {
				log.Error("upsert delivery webhook failed", zap.Error(err)) // never log the key
				writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})

		// Real per-mailbox storage usage for a domain, called by subscriptions-api for the tenant
		// dashboard's Storage Usage section.
		ir.Get("/domains/{domain}/usage-summary", func(w http.ResponseWriter, r *http.Request) {
			domain := chi.URLParam(r, "domain")
			summary, err := sc.DomainUsageSummaryFor(r.Context(), domain)
			if err != nil {
				log.Error("domain usage summary failed", zap.String("domain", domain), zap.Error(err))
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			writeJSON(w, http.StatusOK, summary)
		})

		// Existence check used by subscriptions-api before it lets a tenant assign
		// an address, so a tenant can never claim (and later suspend) a mailbox
		// that already exists for someone else.
		ir.Get("/mailboxes/{email}", func(w http.ResponseWriter, r *http.Request) {
			email := chi.URLParam(r, "email")
			exists, err := sc.MailboxExists(r.Context(), email)
			if err != nil {
				log.Error("mailbox existence check failed", zap.String("email", email), zap.Error(err))
				writeJSON(w, http.StatusBadGateway, map[string]string{"error": "mail server lookup failed"})
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"email": email, "exists": exists})
		})

		// Permanent mailbox delete, for a platform admin flow.
		ir.Delete("/mailboxes/{email}", func(w http.ResponseWriter, r *http.Request) {
			email := chi.URLParam(r, "email")
			if err := sc.DestroyMailbox(r.Context(), email); err != nil {
				log.Error("destroy mailbox failed", zap.String("email", email), zap.Error(err))
				writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
