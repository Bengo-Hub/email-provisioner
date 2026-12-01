package sendlimits

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/platform/backoff"
	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// Source lists the licensed mailboxes and their limits.
type Source interface {
	Mailboxes(ctx context.Context) ([]Mailbox, error)
}

// Mail is the part of the Stalwart client the reconciler uses.
type Mail interface {
	InboundThrottles(ctx context.Context) ([]stalwart.InboundThrottle, error)
	ApplyInboundThrottles(ctx context.Context, ch stalwart.ThrottleChanges) (int, error)
	ReloadSettings(ctx context.Context) ([]string, error)
}

// Guard runs fn under the cross-replica lease; ran is false when another replica holds it.
type Guard func(ctx context.Context, fn func(ctx context.Context) error) (ran bool, err error)

// Config tunes the reconciler. Zero values take the defaults.
type Config struct {
	Policy Policy
	// Interval between scheduled reconciles, default 15m.
	Interval time.Duration
	// Debounce after a licence event before reconciling, default 5s, so a burst of events (a bulk
	// assign) makes one run.
	Debounce time.Duration
	// RunTimeout bounds one reconcile, default 90s.
	RunTimeout time.Duration
	// RetryBase and RetryCap shape the backoff after a failed run, default 30s and 10m.
	RetryBase, RetryCap time.Duration
	// MaxAttempts is how many runs in a row may fail before the reconciler gives up until the next
	// interval, default 5.
	MaxAttempts int
	// StartDelay is the first run's delay, plus jitter, default 20s.
	StartDelay time.Duration
}

func (c Config) withDefaults() Config {
	if c.Interval <= 0 {
		c.Interval = 15 * time.Minute
	}
	if c.Debounce <= 0 {
		c.Debounce = 5 * time.Second
	}
	if c.RunTimeout <= 0 {
		c.RunTimeout = 90 * time.Second
	}
	if c.RetryBase <= 0 {
		c.RetryBase = 30 * time.Second
	}
	if c.RetryCap <= 0 {
		c.RetryCap = 10 * time.Minute
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 5
	}
	if c.StartDelay <= 0 {
		c.StartDelay = 20 * time.Second
	}
	return c
}

// Result describes one reconcile.
type Result struct {
	Mailboxes int
	Tiered    int
	Rules     int
	Created   int
	Updated   int
	Destroyed int
	Skipped   []string
	Reloaded  bool
}

// Reconciler keeps the managed throttle rules equal to the plan data.
type Reconciler struct {
	log     *zap.Logger
	cfg     Config
	src     Source
	mail    Mail
	guard   Guard
	trigger chan struct{}
	// reloadPending is set when rules were saved but the reload failed: the next run sees no diff,
	// so it must reload on its own. Only Run's goroutine touches it.
	reloadPending bool
	// after is time.After, replaceable in tests.
	after func(time.Duration) <-chan time.Time
}

// New builds a reconciler. guard may be nil (single replica, no lease).
func New(log *zap.Logger, cfg Config, src Source, mail Mail, guard Guard) *Reconciler {
	if guard == nil {
		guard = func(ctx context.Context, fn func(ctx context.Context) error) (bool, error) { return true, fn(ctx) }
	}
	return &Reconciler{log: log, cfg: cfg.withDefaults(), src: src, mail: mail, guard: guard,
		trigger: make(chan struct{}, 1), after: time.After}
}

// Notify asks for a reconcile soon (a licence was assigned, changed plan or was released). It
// never blocks: a pending request already covers this one.
func (r *Reconciler) Notify() {
	if r == nil {
		return
	}
	select {
	case r.trigger <- struct{}{}:
	default:
	}
}

// RunOnce reconciles once. On any read failure it changes nothing. Writes the server accepted are
// followed by a settings reload even when some writes were rejected, so the accepted ones apply.
func (r *Reconciler) RunOnce(ctx context.Context) (Result, error) {
	var res Result
	ctx, cancel := context.WithTimeout(ctx, r.cfg.RunTimeout)
	defer cancel()

	mailboxes, err := r.src.Mailboxes(ctx)
	if err != nil {
		return res, fmt.Errorf("read sending limits: %w", err)
	}
	res.Mailboxes = len(mailboxes)
	plan := BuildPlan(mailboxes, r.cfg.Policy)
	res.Tiered, res.Rules, res.Skipped = plan.Tiered, len(plan.Rules), plan.Skipped

	existing, err := r.mail.InboundThrottles(ctx)
	if err != nil {
		return res, fmt.Errorf("read mail server rules: %w", err)
	}
	ch := Diff(existing, plan.Rules)
	if ch.Empty() && !r.reloadPending {
		return res, nil
	}
	applied, applyErr := r.mail.ApplyInboundThrottles(ctx, ch)
	if applyErr == nil {
		res.Created, res.Updated, res.Destroyed = len(ch.Create), len(ch.Update), len(ch.Destroy)
	}
	if applied > 0 || r.reloadPending {
		r.reloadPending = true
		warnings, err := r.mail.ReloadSettings(ctx)
		if err != nil {
			// Saved rules are not live until a reload; reloadPending makes the retry reload even
			// though it will find no diff.
			return res, fmt.Errorf("rules saved but settings reload failed: %w", err)
		}
		r.reloadPending = false
		res.Reloaded = true
		for _, w := range warnings {
			r.log.Warn("mail server reload warning", zap.String("warning", w))
		}
	}
	if applyErr != nil {
		return res, applyErr
	}
	return res, nil
}

// Run reconciles at start (after a jittered delay), every interval, and shortly after each Notify,
// until ctx ends. A failed run is retried with exponential backoff and jitter; after MaxAttempts
// failures in a row it logs an error and waits for the next interval. While retrying, a Notify does
// not cut the backoff short, so a down dependency is never hammered.
func (r *Reconciler) Run(ctx context.Context) {
	r.log.Info("sending limits reconciler started", zap.Duration("interval", r.cfg.Interval),
		zap.Int("default_per_day", r.cfg.Policy.Default.PerDay), zap.Strings("exempt", r.cfg.Policy.Exempt))
	wait := r.cfg.StartDelay + jitter(r.cfg.StartDelay)
	failures := 0
	for {
		timer := r.after(wait)
		select {
		case <-ctx.Done():
			return
		case <-timer:
		case <-r.trigger:
			if failures > 0 {
				// Backing off: the retry picks up the newest data anyway.
				select {
				case <-ctx.Done():
					return
				case <-timer:
				}
			} else {
				select {
				case <-ctx.Done():
					return
				case <-r.after(r.cfg.Debounce):
				}
			}
		}

		// A Notify that arrived meanwhile is covered by this run.
		select {
		case <-r.trigger:
		default:
		}
		err := r.runGuarded(ctx)
		if ctx.Err() != nil {
			return
		}
		wait, failures = r.next(err, failures)
	}
}

// next decides the wait after a run and the new failure count.
func (r *Reconciler) next(err error, failures int) (time.Duration, int) {
	if err == nil {
		return r.cfg.Interval, 0
	}
	failures++
	if failures >= r.cfg.MaxAttempts {
		r.log.Error("sending limits reconcile failed repeatedly, giving up until the next interval; mailbox limits may be stale",
			zap.Int("attempts", failures), zap.Duration("next_try_in", r.cfg.Interval), zap.Error(err))
		return r.cfg.Interval, 0
	}
	delay := backoff.Delay(failures, r.cfg.RetryBase, r.cfg.RetryCap)
	r.log.Warn("sending limits reconcile failed, retrying", zap.Int("attempt", failures),
		zap.Int("max_attempts", r.cfg.MaxAttempts), zap.Duration("retry_in", delay), zap.Error(err))
	return delay, failures
}

func (r *Reconciler) runGuarded(ctx context.Context) error {
	var runErr error
	ran, err := r.guard(ctx, func(ctx context.Context) error {
		res, err := r.RunOnce(ctx)
		runErr = err
		if err != nil {
			return nil
		}
		if res.Created+res.Updated+res.Destroyed > 0 {
			r.log.Info("sending limits applied", zap.Int("mailboxes", res.Mailboxes), zap.Int("tiered", res.Tiered),
				zap.Int("rules", res.Rules), zap.Int("created", res.Created), zap.Int("updated", res.Updated),
				zap.Int("destroyed", res.Destroyed), zap.Bool("reloaded", res.Reloaded))
		} else {
			r.log.Debug("sending limits unchanged", zap.Int("mailboxes", res.Mailboxes), zap.Int("rules", res.Rules))
		}
		if len(res.Skipped) > 0 {
			r.log.Warn("sending limits skipped unusable addresses", zap.Strings("skipped", res.Skipped))
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !ran {
		// Another replica holds the lease and does the work.
		return nil
	}
	return runErr
}

func jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(d) + 1))
}
