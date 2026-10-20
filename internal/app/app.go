// Package app wires email-provisioner's dependencies and runtime lifecycle.
package app

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/nats-io/nats.go"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/config"
	events "github.com/bengobox/email-provisioner/internal/modules/events"
	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// App holds email-provisioner's wired dependencies.
type App struct {
	cfg    *config.Config
	log    *zap.Logger
	nats   *nats.Conn
	server *http.Server
}

// New builds the app: config, logger, Stalwart client, NATS connection +
// subscriptions, and a minimal health-check HTTP server.
func New(ctx context.Context) (*App, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}

	log, err := zap.NewProduction()
	if err != nil {
		return nil, err
	}

	nc, err := nats.Connect(cfg.EventsNATSURL)
	if err != nil {
		return nil, err
	}

	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return nil, err
	}

	stalwartClient := stalwart.New(cfg.StalwartAdminURL, cfg.StalwartAdminUser, cfg.StalwartAdminPassword)

	handler := events.New(log, stalwartClient, cfg.ProvisioningTokenSecret, cfg.MailUIBaseURL, cfg.PlatformFromEmail)
	if err := handler.Subscribe(nc, js); err != nil {
		nc.Close()
		return nil, err
	}

	r := chi.NewRouter()
	r.Get("/healthz/live", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	r.Get("/healthz/ready", func(w http.ResponseWriter, r *http.Request) {
		if nc.IsConnected() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	// Internal-only, unauthenticated (cluster-network-scoped, no Ingress exists
	// for this service — see devops-k8s/apps/email-provisioner/values.yaml's
	// ingress.enabled: false). Consumed by auth-api's lightweight platform
	// monitoring dashboard (internal/clients/k8s/monitor.go), which otherwise
	// has no way to see mail-specific signals like queue depth.
	r.Get("/internal/mail-stats", func(w http.ResponseWriter, r *http.Request) {
		stats, err := stalwartClient.QueueStats(r.Context())
		if err != nil {
			log.Error("mail-stats query failed", zap.Error(err))
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(stats)
	})

	// Self-service custom-domain onboarding (plan Part 1.3) — called S2S by
	// subscriptions-api, which never talks to Stalwart directly.
	r.Post("/internal/domains", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Domain string `json:"domain"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Domain == "" {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "domain is required"})
			return
		}
		domainID, selector, zoneFile, err := stalwartClient.CreateDomain(r.Context(), body.Domain)
		if err != nil {
			log.Error("create domain failed", zap.String("domain", body.Domain), zap.Error(err))
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"stalwart_domain_id": domainID,
			"dkim_selector":      selector,
			"dns_zone_file":      zoneFile,
		})
	})

	// Delivery feedback webhook (2026-10-20) — called S2S by notifications-api when a platform
	// admin rotates the shared signing key. Creates or updates Stalwart's webhook so bounces
	// reach notifications-api; this service is the only one that holds the Stalwart admin login.
	r.Put("/internal/delivery-webhook", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			URL string `json:"url"`
			Key string `json:"key"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil || body.URL == "" || body.Key == "" {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "url and key are required"})
			return
		}
		if !strings.HasPrefix(body.URL, cfg.DeliveryWebhookURLPrefix) {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "url is not an allowed webhook target"})
			return
		}
		if err := stalwartClient.UpsertDeliveryWebhook(r.Context(), body.URL, body.Key); err != nil {
			log.Error("upsert delivery webhook failed", zap.Error(err)) // never log the key
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	// Real per-mailbox storage usage for a domain (plan Part 2b/5, T4) — called
	// S2S by subscriptions-api to feed the tenant dashboard's Storage Usage
	// section, since tenant admins never talk to Stalwart directly.
	r.Get("/internal/domains/{domain}/usage-summary", func(w http.ResponseWriter, r *http.Request) {
		domain := chi.URLParam(r, "domain")
		summary, err := stalwartClient.DomainUsageSummaryFor(r.Context(), domain)
		if err != nil {
			log.Error("domain usage summary failed", zap.String("domain", domain), zap.Error(err))
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(summary)
	})

	// Permanent mailbox hard-delete (plan Part 1.4) — platform-admin-only
	// from mail-ui's side; this endpoint itself is cluster-internal/no-auth
	// like every other /internal/* route here, so mail-ui's own admin gate
	// (httpware.IsPlatformOwner) is the actual authorization boundary.
	r.Delete("/internal/mailboxes/{email}", func(w http.ResponseWriter, r *http.Request) {
		email := chi.URLParam(r, "email")
		if err := stalwartClient.DestroyMailbox(r.Context(), email); err != nil {
			log.Error("destroy mailbox failed", zap.String("email", email), zap.Error(err))
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	return &App{
		cfg:  cfg,
		log:  log,
		nats: nc,
		server: &http.Server{
			Addr:    ":" + strconv.Itoa(cfg.Port),
			Handler: r,
		},
	}, nil
}

// Run starts the health-check HTTP server and blocks until ctx is cancelled.
func (a *App) Run(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		if err := a.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		return a.server.Shutdown(context.Background())
	case err := <-errCh:
		return err
	}
}

// Close releases the app's connections.
func (a *App) Close() {
	if a.nats != nil {
		a.nats.Drain()
	}
	if a.log != nil {
		_ = a.log.Sync()
	}
}
