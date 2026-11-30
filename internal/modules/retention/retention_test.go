package retention

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

type fakeMail struct {
	accounts   []stalwart.MailAccount
	drafts     map[string][]string // accountID -> old draft ids
	failFor    map[string]bool
	listErr    error
	cutoffSeen time.Time
	destroyed  int
	calls      int
}

func (f *fakeMail) ListMailAccounts(context.Context) ([]stalwart.MailAccount, error) {
	return f.accounts, f.listErr
}

func (f *fakeMail) MailboxIDByRole(_ context.Context, accountID, role string) (string, error) {
	f.calls++
	if f.failFor[accountID] {
		return "", errors.New("stalwart unavailable")
	}
	if role != "drafts" {
		return "", nil
	}
	return "drafts-" + accountID, nil
}

func (f *fakeMail) QueryOlderThan(_ context.Context, accountID, _ string, cutoff time.Time, limit int) ([]string, error) {
	f.cutoffSeen = cutoff
	ids := f.drafts[accountID]
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}

func (f *fakeMail) DestroyEmails(_ context.Context, accountID string, ids []string) error {
	f.destroyed += len(ids)
	f.drafts[accountID] = f.drafts[accountID][len(ids):]
	return nil
}

func newJob(m Mail, cfg Config) *Job {
	j := New(zap.NewNop(), cfg, m, nil)
	j.now = func() time.Time { return time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC) }
	return j
}

func TestRunOncePurgesIdleDraftsInBatches(t *testing.T) {
	m := &fakeMail{
		accounts: []stalwart.MailAccount{{ID: "a", Email: "a@x.co"}, {ID: "b", Email: "b@x.co"}},
		drafts:   map[string][]string{"a": {"1", "2", "3", "4", "5"}, "b": {}},
	}
	res := newJob(m, Config{DraftsMaxAge: 30 * 24 * time.Hour, Batch: 2}).RunOnce(context.Background())
	if res.Purged != 5 || res.Accounts != 2 || res.Failed != 0 || res.Aborted {
		t.Fatalf("unexpected result %+v", res)
	}
	want := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	if !m.cutoffSeen.Equal(want) {
		t.Fatalf("cutoff %v, want %v", m.cutoffSeen, want)
	}
}

func TestRunOnceCapsRoundsPerMailbox(t *testing.T) {
	ids := make([]string, 50)
	for i := range ids {
		ids[i] = "x"
	}
	m := &fakeMail{accounts: []stalwart.MailAccount{{ID: "a", Email: "a@x.co"}}, drafts: map[string][]string{"a": ids}}
	res := newJob(m, Config{DraftsMaxAge: time.Hour, Batch: 10, MaxRoundsPerBox: 2}).RunOnce(context.Background())
	if res.Purged != 20 {
		t.Fatalf("purged %d, want 20 (2 rounds of 10)", res.Purged)
	}
}

// The give-up path: a dead mail server stops the run after the configured
// number of failing accounts instead of trying every account.
func TestRunOnceStopsAfterConsecutiveFailures(t *testing.T) {
	accounts := []stalwart.MailAccount{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d"}, {ID: "e"}}
	m := &fakeMail{accounts: accounts, drafts: map[string][]string{},
		failFor: map[string]bool{"a": true, "b": true, "c": true, "d": true, "e": true}}
	res := newJob(m, Config{DraftsMaxAge: time.Hour, MaxConsecutiveErr: 3}).RunOnce(context.Background())
	if !res.Aborted || res.Failed != 3 || m.calls != 3 {
		t.Fatalf("expected abort after 3 failures, got %+v calls=%d", res, m.calls)
	}
}

func TestRunOnceAbortsWhenAccountsCannotBeListed(t *testing.T) {
	m := &fakeMail{listErr: errors.New("down")}
	if res := newJob(m, Config{DraftsMaxAge: time.Hour}).RunOnce(context.Background()); !res.Aborted {
		t.Fatal("expected an aborted run")
	}
}

func TestDisabledWhenMaxAgeIsZero(t *testing.T) {
	if newJob(&fakeMail{}, Config{}).Enabled() {
		t.Fatal("job must be off when DraftsMaxAge is 0")
	}
}
