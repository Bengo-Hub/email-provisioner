package app

import (
	"context"
	"time"

	sharedcache "github.com/Bengo-Hub/cache"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/config"
	"github.com/bengobox/email-provisioner/internal/modules/retention"
	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// retentionLockKey keeps the retention job on one pod at a time.
const retentionLockKey = "email-provisioner:mail-retention:lease"

// buildRedis returns the shared Redis client used for the background jobs'
// leases, or nil when REDIS_ADDR is unset. A Redis that is down at startup is
// logged, not fatal: the client reconnects and leases fail until it answers.
func buildRedis(ctx context.Context, cfg *config.Config, log *zap.Logger) (redis.UniversalClient, []func()) {
	if cfg.RedisAddr == "" {
		return nil, nil
	}
	rdb, err := sharedcache.NewRedis(ctx, sharedcache.RedisConfig{Addr: cfg.RedisAddr, Password: cfg.RedisPassword})
	if rdb == nil {
		log.Error("redis client could not be created; background jobs that need a lease stay off", zap.Error(err))
		return nil, nil
	}
	if err != nil {
		log.Warn("redis not reachable at startup, background jobs will wait for it", zap.Error(err))
	}
	return rdb, []func(){func() { _ = rdb.Close() }}
}

// buildRetention returns the drafts retention job, or nil when it is off.
func buildRetention(cfg *config.Config, log *zap.Logger, sc *stalwart.Client, rdb redis.UniversalClient) *retention.Job {
	if cfg.MailDraftsRetention <= 0 {
		return nil
	}
	if rdb == nil {
		log.Error("mail retention job is off: it needs Redis (REDIS_ADDR) for its lease")
		return nil
	}
	return retention.New(log.Named("retention"),
		retention.Config{DraftsMaxAge: cfg.MailDraftsRetention, Interval: cfg.MailRetentionInterval},
		sc,
		func(ctx context.Context, fn func(ctx context.Context) error) (bool, error) {
			return sharedcache.RunExclusive(ctx, rdb, log, retentionLockKey, 5*time.Minute, fn)
		},
	)
}
