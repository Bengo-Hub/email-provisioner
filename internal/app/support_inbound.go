package app

import (
	"context"
	"time"

	sharedcache "github.com/Bengo-Hub/cache"
	"github.com/Bengo-Hub/httpware/objectstore"
	"github.com/nats-io/nats.go"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/config"
	"github.com/bengobox/email-provisioner/internal/modules/supportinbound"
	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// supportInboundLockKey is the Redis lease that keeps the reader on one pod at a time.
const supportInboundLockKey = "email-provisioner:support-inbound:lease"

// buildSupportInbound returns the reader, or nil when it is off. It is off unless
// SUPPORT_INBOUND_ACCOUNTS lists at least one mailbox, and it also stays off (logged, never a
// startup failure) when Redis or object storage is missing: without Redis two pods could read the
// same message and nothing would dedupe it, and without storage attachments would be lost.
func buildSupportInbound(ctx context.Context, cfg *config.Config, log *zap.Logger, sc *stalwart.Client, js nats.JetStreamContext) (*supportinbound.Reader, []func()) {
	accounts := cfg.SupportAccounts()
	if len(accounts) == 0 {
		return nil, nil
	}
	if cfg.RedisAddr == "" {
		log.Error("support inbound reader is off: SUPPORT_INBOUND_ACCOUNTS is set but REDIS_ADDR is not")
		return nil, nil
	}
	rdb, err := sharedcache.NewRedis(ctx, sharedcache.RedisConfig{Addr: cfg.RedisAddr, Password: cfg.RedisPassword})
	if rdb == nil {
		log.Error("support inbound reader is off: redis client", zap.Error(err))
		return nil, nil
	}
	if err != nil {
		// The client reconnects on its own; the lease simply fails until Redis answers.
		log.Warn("redis not reachable at startup, support inbound reader will wait for it", zap.Error(err))
	}
	closers := []func(){func() { _ = rdb.Close() }}

	supportinbound.RegisterMediaType()
	store, err := objectstore.New(supportinbound.StoreService, objectstore.FromEnv())
	if err != nil || !store.Enabled() {
		log.Error("support inbound reader is off: object storage (OBJECT_STORAGE_*) is not configured", zap.Error(err))
		return nil, closers
	}
	if !store.Remote() {
		log.Warn("support inbound attachments go to the local MEDIA_ROOT, not object storage")
	}

	reader := supportinbound.New(log,
		supportinbound.Config{
			Accounts: accounts,
			Interval: cfg.SupportInboundInterval,
			Batch:    cfg.SupportInboundBatch,
			Routing: supportinbound.Routing{
				Domain:          cfg.SupportInboundDomain,
				PlatformAddress: cfg.SupportPlatformAddress,
				PlatformSlug:    cfg.SupportPlatformTenantSlug,
			},
		},
		sc,
		store,
		supportinbound.JetStreamPublisher{JS: js},
		supportinbound.NewRedisDeduper(rdb, cfg.SupportInboundDedupeTTL),
		func(ctx context.Context, fn func(ctx context.Context) error) (bool, error) {
			return sharedcache.RunExclusive(ctx, rdb, log, supportInboundLockKey, time.Minute, fn)
		},
	)
	return reader, closers
}
