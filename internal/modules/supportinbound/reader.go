// Package supportinbound reads support mailboxes over JMAP and publishes one
// email.inbound.support event per customer message, for ticketing-api to turn into tickets.
//
// email-provisioner is the platform's only JMAP client and the only holder of the Stalwart admin
// login, so ticketing never reads mail itself. Each tick, under a Redis lease so only one pod
// reads at a time, the reader asks every configured mailbox for unseen inbox messages, skips
// automatic mail, copies attachments to object storage, publishes the event and marks the message
// seen. A Redis record per Message-ID stops a crash between publish and seen from sending the
// same message twice.
package supportinbound

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/platform/backoff"
	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// Mail is the part of the Stalwart client the reader uses.
type Mail interface {
	AccountIDForEmail(ctx context.Context, email string) (string, error)
	InboxID(ctx context.Context, accountID string) (string, error)
	QueryUnseen(ctx context.Context, accountID, mailboxID string, limit int) ([]string, error)
	GetEmails(ctx context.Context, accountID string, ids []string) ([]stalwart.InboundEmail, error)
	MarkSeen(ctx context.Context, accountID string, ids []string) error
	DownloadBlob(ctx context.Context, accountID, blobID, name, contentType string, maxBytes int64) ([]byte, error)
}

// Guard runs fn on at most one replica at a time. Production passes a cache.RunExclusive closure.
type Guard func(ctx context.Context, fn func(ctx context.Context) error) (ran bool, err error)

// Config is the reader's settings.
type Config struct {
	Accounts []string
	Interval time.Duration
	Batch    int
	Routing  Routing
}

// maxAttachmentAttempts is how many ticks an attachment may fail to copy before the message is
// published without it, so one broken blob never blocks a customer's message forever.
const maxAttachmentAttempts = 5

// Reader polls the configured mailboxes.
type Reader struct {
	log   *zap.Logger
	cfg   Config
	mail  Mail
	store BlobStore
	pub   Publisher
	dedup Deduper
	guard Guard

	mu       sync.Mutex
	accounts map[string]mailboxRef // address -> resolved account and inbox
	attempts map[string]int        // dedupe key -> failed attachment attempts
	backoffs map[string]accountBackoff

	now func() time.Time
}

// accountBackoffCap bounds how long a failing mailbox is skipped between polls.
const accountBackoffCap = 15 * time.Minute

// accountBackoffAlertAfter is the run of failed polls after which each failure is logged as an
// error rather than a warning.
const accountBackoffAlertAfter = 5

// accountBackoff tracks a mailbox whose polls keep failing, so it is retried at a growing,
// jittered interval instead of every tick.
type accountBackoff struct {
	failures int
	until    time.Time
}

type mailboxRef struct{ accountID, inboxID string }

// New builds a reader. Interval is clamped to 10 s .. 10 min and Batch to 1 .. 100.
func New(log *zap.Logger, cfg Config, mail Mail, store BlobStore, pub Publisher, dedup Deduper, guard Guard) *Reader {
	if cfg.Interval < 10*time.Second {
		cfg.Interval = 10 * time.Second
	}
	if cfg.Interval > 10*time.Minute {
		cfg.Interval = 10 * time.Minute
	}
	if cfg.Batch <= 0 || cfg.Batch > 100 {
		cfg.Batch = 25
	}
	return &Reader{
		log: log.Named("support_inbound"), cfg: cfg, mail: mail, store: store, pub: pub, dedup: dedup, guard: guard,
		accounts: map[string]mailboxRef{}, attempts: map[string]int{}, backoffs: map[string]accountBackoff{},
		now: time.Now,
	}
}

// Run polls until ctx ends. It is a bounded fallback poll: Stalwart offers JMAP push, which can
// replace the ticker later without changing the processing below.
func (r *Reader) Run(ctx context.Context) {
	r.log.Info("support inbound reader started", zap.Strings("accounts", r.cfg.Accounts), zap.Duration("interval", r.cfg.Interval))
	t := time.NewTicker(r.cfg.Interval)
	defer t.Stop()
	for {
		r.Tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Tick runs one poll of every account under the guard.
func (r *Reader) Tick(ctx context.Context) {
	ran, err := r.guard(ctx, func(ctx context.Context) error {
		for _, addr := range r.cfg.Accounts {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			start := r.now()
			if r.inBackoff(addr, start) {
				continue
			}
			actx, cancel := context.WithTimeout(ctx, 2*time.Minute)
			err := r.pollAccount(actx, addr)
			cancel()
			if err != nil {
				r.recordFailure(addr, start, err)
			} else {
				r.recordSuccess(addr)
			}
		}
		return nil
	})
	if err != nil && ctx.Err() == nil {
		r.log.Warn("support inbound tick skipped", zap.Bool("ran", ran), zap.Error(err))
	}
}

// inBackoff reports whether addr is still waiting out a backoff at now.
func (r *Reader) inBackoff(addr string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.backoffs[addr]
	return ok && now.Before(b.until)
}

// recordFailure puts addr into backoff. The delay starts at half an interval, so a short blip
// still retries on the next tick, doubles per consecutive failure with jitter, and is capped at
// accountBackoffCap.
func (r *Reader) recordFailure(addr string, start time.Time, err error) {
	r.mu.Lock()
	b := r.backoffs[addr]
	b.failures++
	delay := backoff.Delay(b.failures, r.cfg.Interval/2, accountBackoffCap)
	b.until = start.Add(delay)
	r.backoffs[addr] = b
	r.mu.Unlock()

	fields := []zap.Field{zap.String("account", addr), zap.Int("consecutive_failures", b.failures),
		zap.Duration("retry_in", delay), zap.Error(err)}
	if b.failures >= accountBackoffAlertAfter {
		r.log.Error("support inbound mailbox keeps failing, polling it in backoff", fields...)
		return
	}
	r.log.Warn("support inbound poll failed, mailbox in backoff", fields...)
}

// recordSuccess clears any backoff for addr.
func (r *Reader) recordSuccess(addr string) {
	r.mu.Lock()
	b, ok := r.backoffs[addr]
	delete(r.backoffs, addr)
	r.mu.Unlock()
	if ok {
		r.log.Info("support inbound mailbox recovered", zap.String("account", addr), zap.Int("after_failures", b.failures))
	}
}

func (r *Reader) resolve(ctx context.Context, addr string) (mailboxRef, error) {
	r.mu.Lock()
	ref, ok := r.accounts[addr]
	r.mu.Unlock()
	if ok {
		return ref, nil
	}
	accountID, err := r.mail.AccountIDForEmail(ctx, addr)
	if err != nil {
		return mailboxRef{}, err
	}
	inboxID, err := r.mail.InboxID(ctx, accountID)
	if err != nil {
		return mailboxRef{}, err
	}
	ref = mailboxRef{accountID: accountID, inboxID: inboxID}
	r.mu.Lock()
	r.accounts[addr] = ref
	r.mu.Unlock()
	return ref, nil
}

func (r *Reader) pollAccount(ctx context.Context, addr string) error {
	ref, err := r.resolve(ctx, addr)
	if err != nil {
		return fmt.Errorf("resolve mailbox: %w", err)
	}
	ids, err := r.mail.QueryUnseen(ctx, ref.accountID, ref.inboxID, r.cfg.Batch)
	if err != nil {
		r.forget(addr) // the account or inbox may have been recreated
		return err
	}
	if len(ids) == 0 {
		return nil
	}
	emails, err := r.mail.GetEmails(ctx, ref.accountID, ids)
	if err != nil {
		return err
	}
	var seen []string
	for _, e := range emails {
		if r.process(ctx, addr, ref.accountID, e) {
			seen = append(seen, e.ID)
		}
	}
	return r.mail.MarkSeen(ctx, ref.accountID, seen)
}

func (r *Reader) forget(addr string) {
	r.mu.Lock()
	delete(r.accounts, addr)
	r.mu.Unlock()
}

// process handles one message and reports whether it is done (to be marked seen). A message that
// hit a temporary error stays unseen and is tried again on the next tick.
func (r *Reader) process(ctx context.Context, mailbox, accountID string, e stalwart.InboundEmail) bool {
	key := DedupeKey(first(e.MessageID), accountID, e.ID)
	log := r.log.With(zap.String("account", mailbox), zap.String("jmap_id", e.ID), zap.String("dedupe_key", key))

	done, err := r.dedup.Published(ctx, key)
	if err != nil {
		log.Warn("dedupe lookup failed, retrying next tick", zap.Error(err))
		return false
	}
	if done {
		log.Info("message already published, marking seen")
		return true
	}
	if reason := SkipReason(e, r.cfg.Routing.Domain); reason != "" {
		log.Info("skipping automatic message", zap.String("reason", reason))
		return true
	}
	recipient, slug, platform, ok := r.cfg.Routing.Resolve(e, mailbox)
	if !ok {
		log.Warn("no tenant for message, leaving it in the mailbox as seen")
		return true
	}

	refs, err := r.copyAttachments(ctx, accountID, key, OwnerSegment(slug, platform), e.Attachments)
	if err != nil {
		log.Warn("attachment copy failed, retrying next tick", zap.Error(err))
		return false
	}

	ev := BuildEvent(e, key, recipient, slug, refs)
	if err := r.pub.Publish(ctx, ev); err != nil {
		log.Warn("publish failed, retrying next tick", zap.Error(err))
		return false
	}
	if err := r.dedup.MarkPublished(ctx, key); err != nil {
		// Marking the message seen below still prevents a second publish from this mailbox.
		log.Warn("dedupe record failed after publish", zap.Error(err))
	}
	r.clearAttempts(key)
	log.Info("inbound support message published", zap.String("tenant", slug), zap.Int("attachments", len(refs)))
	return true
}

// copyAttachments stores the planned attachments and returns their refs. A failure returns an
// error so the message is retried, until maxAttachmentAttempts, after which the failing file is
// left out.
func (r *Reader) copyAttachments(ctx context.Context, accountID, key, owner string, parts []stalwart.BodyPart) ([]AttachmentRef, error) {
	keep, skipped := PlanAttachments(parts)
	if skipped > 0 {
		r.log.Info("attachments left out by size or count cap", zap.String("dedupe_key", key), zap.Int("skipped", skipped))
	}
	refs := make([]AttachmentRef, 0, len(keep))
	for i, p := range keep {
		ref, err := r.copyOne(ctx, accountID, key, owner, i, p)
		if err != nil {
			if r.bumpAttempts(key) < maxAttachmentAttempts {
				return nil, err
			}
			r.log.Error("giving up on attachment", zap.String("dedupe_key", key), zap.String("filename", p.Name), zap.Error(err))
			continue
		}
		refs = append(refs, ref)
	}
	return refs, nil
}

func (r *Reader) copyOne(ctx context.Context, accountID, key, owner string, i int, p stalwart.BodyPart) (AttachmentRef, error) {
	data, err := r.mail.DownloadBlob(ctx, accountID, p.BlobID, p.Name, p.Type, MaxAttachmentBytes)
	if err != nil {
		return AttachmentRef{}, err
	}
	name := SafeFilename(i, p.Name)
	objKey, err := AttachmentKey(r.store, owner, key, name)
	if err != nil {
		return AttachmentRef{}, err
	}
	ct := strings.TrimSpace(p.Type)
	if ct == "" {
		ct = "application/octet-stream"
	}
	if err := r.store.Put(ctx, objKey, data, ct); err != nil {
		return AttachmentRef{}, err
	}
	filename := strings.TrimSpace(p.Name)
	if filename == "" {
		filename = name
	}
	return AttachmentRef{Key: objKey, Filename: filename, ContentType: ct, Size: int64(len(data))}, nil
}

func (r *Reader) bumpAttempts(key string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.attempts[key]++
	return r.attempts[key]
}

func (r *Reader) clearAttempts(key string) {
	r.mu.Lock()
	delete(r.attempts, key)
	r.mu.Unlock()
}
