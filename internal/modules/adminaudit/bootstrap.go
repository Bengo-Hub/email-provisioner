package adminaudit

import (
	"context"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/platform/backoff"
	"github.com/bengobox/email-provisioner/internal/platform/database"
)

// Bootstrap timings. Each migration attempt is bounded, and failed attempts back off with jitter up
// to a cap, so an unreachable database costs one log line every few minutes and nothing else.
const (
	migrateAttemptTimeout = 2 * time.Minute
	retryBase             = 5 * time.Second
	retryCap              = 5 * time.Minute
	// errorEvery makes every nth failed attempt an error log, the rest warnings.
	errorEvery = 5
)

// Holder hands out the Store once the database is migrated. Until then Get returns nil and the
// HTTP layer answers 503 at once. The zero value is a Holder that is never ready.
type Holder struct {
	store atomic.Pointer[storeBox]
}

type storeBox struct{ s Store }

// Get returns the ready store, or nil.
func (h *Holder) Get() Store {
	if h == nil {
		return nil
	}
	if b := h.store.Load(); b != nil {
		return b.s
	}
	return nil
}

// Set marks s as the ready store. Tests use it to inject a fake.
func (h *Holder) Set(s Store) { h.store.Store(&storeBox{s: s}) }

// Start migrates the database in the background and makes the store ready when that succeeds.
// It never blocks the caller: with no URL it logs once and stays not ready; with an unreachable
// database it retries with backoff until ctx ends. The returned func closes the pool.
func (h *Holder) Start(ctx context.Context, log *zap.Logger, url, migrateURL string) (closeFn func()) {
	if url == "" {
		log.Warn("POSTGRES_URL is not set: the admin audit log answers 503 until it is")
		return func() {}
	}
	if migrateURL == "" {
		log.Warn("POSTGRES_MIGRATE_URL is not set; migrating the audit database through POSTGRES_URL")
		migrateURL = url
	}
	client, db, err := database.Open(url)
	if err != nil {
		log.Error("open audit database failed: the admin audit log stays unavailable", zap.Error(err))
		return func() {}
	}

	go func() {
		for attempt := 1; ; attempt++ {
			actx, cancel := context.WithTimeout(ctx, migrateAttemptTimeout)
			err := database.Migrate(actx, migrateURL)
			cancel()
			if err == nil {
				h.Set(NewEntStore(client))
				log.Info("admin audit log ready", zap.Int("attempts", attempt))
				return
			}
			if ctx.Err() != nil {
				return
			}
			delay := backoff.Delay(attempt, retryBase, retryCap)
			fields := []zap.Field{zap.Int("attempt", attempt), zap.Duration("retry_in", delay), zap.Error(err)}
			if attempt%errorEvery == 0 {
				log.Error("audit database migration keeps failing; the admin audit log answers 503", fields...)
			} else {
				log.Warn("audit database migration failed, retrying", fields...)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
		}
	}()

	return func() { _ = db.Close() }
}
