// Package retention purges mail that a storage policy says should not be kept.
//
// Trash and Junk are expunged by Stalwart itself (x:DataRetention
// expungeTrashAfter, 24h since 2026-12-01). Stalwart has no setting for
// Drafts, so this job removes drafts that have not been saved for
// DraftsMaxAge (default 30 days, owner decision 2026-11-30).
//
// It follows the never-stall rules: one run per interval with jitter, under a
// Redis lease so only one pod runs it, a timeout per account, bounded batches
// and rounds per account, and a run that stops early (with a loud log) after
// several consecutive Stalwart failures instead of hammering a broken server.
package retention

import (
	"context"
	"math/rand/v2"
	"time"

	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// Mail is the subset of the Stalwart client the job needs.
type Mail interface {
	ListMailAccounts(ctx context.Context) ([]stalwart.MailAccount, error)
	MailboxIDByRole(ctx context.Context, accountID, role string) (string, error)
	QueryOlderThan(ctx context.Context, accountID, mailboxID string, cutoff time.Time, limit int) ([]string, error)
	DestroyEmails(ctx context.Context, accountID string, ids []string) error
}

// Guard runs fn under a cross-pod lease. ran is false when another pod holds it.
type Guard func(ctx context.Context, fn func(ctx context.Context) error) (ran bool, err error)

// Config tunes the job. Zero values fall back to safe defaults.
type Config struct {
	DraftsMaxAge      time.Duration // 0 disables the drafts purge
	Interval          time.Duration // between runs, default 1h
	Batch             int           // ids per destroy call, default 200
	MaxRoundsPerBox   int           // batches per mailbox per run, default 25 (5,000 messages)
	AccountTimeout    time.Duration // per account, default 2m
	MaxConsecutiveErr int           // stop the run after this many failing accounts in a row, default 3
}

func (c Config) withDefaults() Config {
	if c.Interval <= 0 {
		c.Interval = time.Hour
	}
	if c.Batch <= 0 {
		c.Batch = 200
	}
	if c.MaxRoundsPerBox <= 0 {
		c.MaxRoundsPerBox = 25
	}
	if c.AccountTimeout <= 0 {
		c.AccountTimeout = 2 * time.Minute
	}
	if c.MaxConsecutiveErr <= 0 {
		c.MaxConsecutiveErr = 3
	}
	return c
}

// Result summarises one run.
type Result struct {
	Accounts int
	Purged   int
	Failed   int
	Aborted  bool
}

// Job is the drafts retention job.
type Job struct {
	log   *zap.Logger
	cfg   Config
	mail  Mail
	guard Guard
	now   func() time.Time
}

// New builds the job.
func New(log *zap.Logger, cfg Config, mail Mail, guard Guard) *Job {
	return &Job{log: log, cfg: cfg.withDefaults(), mail: mail, guard: guard, now: time.Now}
}

// Enabled reports whether there is anything to purge.
func (j *Job) Enabled() bool { return j.cfg.DraftsMaxAge > 0 }

// Run executes the job once per interval until ctx ends. The first run waits
// a random part of the interval so restarts do not all purge at once.
func (j *Job) Run(ctx context.Context) {
	if !j.Enabled() {
		j.log.Info("mail retention job is off (MAIL_DRAFTS_RETENTION=0)")
		return
	}
	j.log.Info("mail retention job started", zap.Duration("drafts_max_age", j.cfg.DraftsMaxAge), zap.Duration("interval", j.cfg.Interval))
	wait := time.Duration(rand.Int64N(int64(j.cfg.Interval/4) + 1))
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		ran, err := j.guard(ctx, func(ctx context.Context) error {
			res := j.RunOnce(ctx)
			level := j.log.Info
			if res.Aborted || res.Failed > 0 {
				level = j.log.Warn
			}
			level("mail retention run finished", zap.Int("accounts", res.Accounts), zap.Int("drafts_purged", res.Purged),
				zap.Int("accounts_failed", res.Failed), zap.Bool("aborted", res.Aborted))
			return nil
		})
		if err != nil && ctx.Err() == nil {
			j.log.Warn("mail retention run skipped", zap.Bool("ran", ran), zap.Error(err))
		}
		// Next run one interval later, with up to 10% jitter.
		wait = j.cfg.Interval + time.Duration(rand.Int64N(int64(j.cfg.Interval/10)+1))
	}
}

// RunOnce purges idle drafts in every account and returns what it did.
func (j *Job) RunOnce(ctx context.Context) Result {
	var res Result
	accounts, err := j.mail.ListMailAccounts(ctx)
	if err != nil {
		j.log.Error("mail retention: cannot list accounts, run aborted", zap.Error(err))
		res.Aborted = true
		return res
	}
	cutoff := j.now().Add(-j.cfg.DraftsMaxAge)
	consecutive := 0
	for _, acc := range accounts {
		if ctx.Err() != nil {
			res.Aborted = true
			return res
		}
		res.Accounts++
		actx, cancel := context.WithTimeout(ctx, j.cfg.AccountTimeout)
		n, err := j.purgeDrafts(actx, acc.ID, cutoff)
		cancel()
		res.Purged += n
		if err != nil {
			res.Failed++
			consecutive++
			j.log.Warn("mail retention: account failed", zap.String("account", acc.Email), zap.Error(err))
			if consecutive >= j.cfg.MaxConsecutiveErr {
				j.log.Error("mail retention: stopping run after consecutive failures; the mail server may be down",
					zap.Int("consecutive_failures", consecutive))
				res.Aborted = true
				return res
			}
			continue
		}
		consecutive = 0
	}
	return res
}

func (j *Job) purgeDrafts(ctx context.Context, accountID string, cutoff time.Time) (int, error) {
	draftsID, err := j.mail.MailboxIDByRole(ctx, accountID, "drafts")
	if err != nil || draftsID == "" {
		return 0, err
	}
	purged := 0
	for round := 0; round < j.cfg.MaxRoundsPerBox; round++ {
		ids, err := j.mail.QueryOlderThan(ctx, accountID, draftsID, cutoff, j.cfg.Batch)
		if err != nil {
			return purged, err
		}
		if len(ids) == 0 {
			return purged, nil
		}
		if err := j.mail.DestroyEmails(ctx, accountID, ids); err != nil {
			return purged, err
		}
		purged += len(ids)
	}
	return purged, nil
}
