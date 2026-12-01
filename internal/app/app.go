// Package app wires email-provisioner's dependencies and runtime lifecycle.
package app

import (
	"context"
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"
	"github.com/nats-io/nats.go"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/config"
	"github.com/bengobox/email-provisioner/internal/modules/adminaudit"
	events "github.com/bengobox/email-provisioner/internal/modules/events"
	"github.com/bengobox/email-provisioner/internal/modules/retention"
	"github.com/bengobox/email-provisioner/internal/modules/sendlimits"
	"github.com/bengobox/email-provisioner/internal/modules/setuplink"
	"github.com/bengobox/email-provisioner/internal/modules/supportinbound"
	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// App holds email-provisioner's wired dependencies.
type App struct {
	cfg    *config.Config
	log    *zap.Logger
	nats   *nats.Conn
	server *http.Server
	// inbound is the support inbound reader, nil while it is off.
	inbound *supportinbound.Reader
	// retention purges idle drafts, nil while it is off.
	retention *retention.Job
	// sendLimits keeps the per-plan sending limits on the mail server, nil while it is off.
	sendLimits *sendlimits.Reconciler
	closers    []func()
}

// New builds the app: config, logger, Stalwart client, NATS connection and subscriptions, the
// optional support inbound reader, and the HTTP server (health checks and /internal routes).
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

	a := &App{cfg: cfg, log: log, nats: nc}
	rdb, closers := buildRedis(ctx, cfg, log)
	a.closers = closers
	// Built before the consumer subscribes, so every licence event can ask it for a reconcile.
	a.sendLimits = buildSendLimits(cfg, log, stalwartClient, rdb)

	handler := events.New(log, stalwartClient, cfg.ProvisioningTokenSecret, cfg.MailUIBaseURL, cfg.PlatformFromEmail)
	if a.sendLimits != nil {
		handler.SetSendLimitsNotifier(a.sendLimits)
	}
	if err := handler.Subscribe(nc, js); err != nil {
		for _, c := range a.closers {
			c()
		}
		nc.Close()
		return nil, err
	}

	if cfg.InternalServiceKey == "" {
		log.Error("INTERNAL_SERVICE_KEY is not set: every /internal route will answer 401 until it is")
	}

	a.inbound = buildSupportInbound(cfg, log, stalwartClient, js, rdb)
	a.retention = buildRetention(cfg, log, stalwartClient, rdb)

	r := chi.NewRouter()
	r.Get("/healthz/live", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	r.Get("/healthz/ready", func(w http.ResponseWriter, r *http.Request) {
		if nc.IsConnected() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	// Admin audit log: migrates in the background and never blocks startup or readiness.
	audit := &adminaudit.Holder{}
	a.closers = append(a.closers, audit.Start(ctx, log, cfg.PostgresURL, cfg.PostgresMigrateURL))
	mountInternal(r, cfg, log, stalwartClient, adminDeps{
		log:       log,
		audit:     audit,
		mailboxes: stalwartClient,
		links: setuplink.Sender{
			Secret: cfg.ProvisioningTokenSecret, BaseURL: cfg.MailUIBaseURL, From: cfg.PlatformFromEmail, Mail: stalwartClient,
		},
	})

	a.server = &http.Server{
		Addr:    ":" + strconv.Itoa(cfg.Port),
		Handler: r,
	}
	return a, nil
}

// Run starts the HTTP server and the support inbound reader, and blocks until ctx is cancelled.
func (a *App) Run(ctx context.Context) error {
	if a.inbound != nil {
		go a.inbound.Run(ctx)
	}
	if a.retention != nil {
		go a.retention.Run(ctx)
	}
	if a.sendLimits != nil {
		go a.sendLimits.Run(ctx)
	}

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
	for _, c := range a.closers {
		c()
	}
	if a.nats != nil {
		a.nats.Drain()
	}
	if a.log != nil {
		_ = a.log.Sync()
	}
}
