package app

import (
	"context"
	"os"
	"strings"
	"time"

	sharedcache "github.com/Bengo-Hub/cache"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/config"
	"github.com/bengobox/email-provisioner/internal/modules/sendlimits"
	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// sendLimitsLockKey keeps the sending-limits reconcile on one pod at a time.
const sendLimitsLockKey = "email-provisioner:send-limits:lease"

// buildSendLimits returns the sending-limits reconciler, or nil (with the reason logged) when it
// cannot run. Its absence never affects the licence consumer or any route.
func buildSendLimits(cfg *config.Config, log *zap.Logger, sc *stalwart.Client, rdb redis.UniversalClient) *sendlimits.Reconciler {
	log = log.Named("send_limits")
	switch {
	case !cfg.SendLimitsEnabled:
		log.Info("sending limits reconciler is off (SEND_LIMITS_ENABLED=false)")
		return nil
	case !strings.EqualFold(strings.TrimSpace(os.Getenv("STALWART_SCHEMA")), "v1"):
		log.Warn("sending limits reconciler is off: it needs STALWART_SCHEMA=v1 (x:MtaInboundThrottle on Stalwart v1.2)")
		return nil
	case cfg.SubscriptionsAPIBaseURL == "" || cfg.InternalServiceKey == "":
		log.Error("sending limits reconciler is off: SUBSCRIPTION_BASE_URL and INTERNAL_SERVICE_KEY are required")
		return nil
	}
	var guard sendlimits.Guard
	if rdb != nil {
		guard = func(ctx context.Context, fn func(ctx context.Context) error) (bool, error) {
			return sharedcache.RunExclusive(ctx, rdb, log, sendLimitsLockKey, 5*time.Minute, fn)
		}
	} else {
		// One replica today; without Redis it runs without a lease.
		log.Warn("sending limits reconciler runs without a lease (REDIS_ADDR unset); keep replicaCount at 1")
	}
	return sendlimits.New(log, sendlimits.Config{
		Interval: cfg.SendLimitsInterval,
		Policy: sendlimits.Policy{
			Default: sendlimits.Limits{
				PerMinute:        cfg.SendLimitDefaultPerMinute,
				PerHour:          cfg.SendLimitDefaultPerHour,
				PerDay:           cfg.SendLimitDefaultPerDay,
				RecipientsPerDay: cfg.SendLimitDefaultRecipientsPerDay,
			},
			Exempt: cfg.SendLimitExemptList(),
		},
	}, sendlimits.NewHTTPSource(cfg.SubscriptionsAPIBaseURL, cfg.InternalServiceKey), sc, guard)
}
