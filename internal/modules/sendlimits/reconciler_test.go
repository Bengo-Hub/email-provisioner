package sendlimits

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

type fakeSource struct {
	mu    sync.Mutex
	list  []Mailbox
	err   error
	calls int
}

func (f *fakeSource) Mailboxes(context.Context) ([]Mailbox, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.list, f.err
}

func (f *fakeSource) count() int { f.mu.Lock(); defer f.mu.Unlock(); return f.calls }

// fakeMail keeps rules in memory like the server does.
type fakeMail struct {
	mu        sync.Mutex
	rules     []stalwart.InboundThrottle
	nextID    int
	listErr   error
	applyErr  error
	reloadErr error
	applies   int
	reloads   int
}

func (f *fakeMail) InboundThrottles(context.Context) ([]stalwart.InboundThrottle, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]stalwart.InboundThrottle(nil), f.rules...), f.listErr
}

func (f *fakeMail) ApplyInboundThrottles(_ context.Context, ch stalwart.ThrottleChanges) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ch.Empty() {
		return 0, nil
	}
	f.applies++
	if f.applyErr != nil {
		return 0, f.applyErr
	}
	gone := map[string]bool{}
	for _, id := range ch.Destroy {
		gone[id] = true
	}
	var kept []stalwart.InboundThrottle
	for _, r := range f.rules {
		if gone[r.ID] {
			continue
		}
		for _, u := range ch.Update {
			if u.ID == r.ID {
				r = u
			}
		}
		kept = append(kept, r)
	}
	for _, c := range ch.Create {
		f.nextID++
		c.ID = "n" + string(rune('0'+f.nextID))
		kept = append(kept, c)
	}
	f.rules = kept
	return len(ch.Create) + len(ch.Update) + len(ch.Destroy), nil
}

func (f *fakeMail) ReloadSettings(context.Context) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reloads++
	return nil, f.reloadErr
}

var stockRule = stalwart.InboundThrottle{ID: "s1", Description: "Sender IP throttle", Enable: true, Keys: []string{"remoteIp"}, Match: "true", Count: 5, Period: time.Second}

func TestRunOnceAppliesThenIsIdempotent(t *testing.T) {
	src := &fakeSource{list: []Mailbox{{Email: "jane@acme.co.ke", PlanCode: "EMAIL_LITE", Limits: lite}}}
	mail := &fakeMail{rules: []stalwart.InboundThrottle{stockRule}}
	r := New(zap.NewNop(), Config{Policy: Policy{Default: Limits{PerDay: 300}}}, src, mail, nil)

	res, err := r.RunOnce(context.Background())
	if err != nil || res.Created != 5 || !res.Reloaded || mail.reloads != 1 {
		t.Fatalf("first run %+v err %v reloads %d", res, err, mail.reloads)
	}
	res, err = r.RunOnce(context.Background())
	if err != nil || res.Created+res.Updated+res.Destroyed != 0 || mail.applies != 1 || mail.reloads != 1 {
		t.Fatalf("second run must write nothing: %+v applies %d reloads %d", res, mail.applies, mail.reloads)
	}

	// Unassigning the last licence removes the tier rules but keeps the floor and the stock rule.
	src.list = nil
	res, err = r.RunOnce(context.Background())
	if err != nil || res.Destroyed != 4 || mail.reloads != 2 {
		t.Fatalf("unassign run %+v err %v", res, err)
	}
	if len(mail.rules) != 2 || mail.rules[0].ID != "s1" {
		t.Fatalf("left %v", descs(mail.rules))
	}
}

func TestRunOnceChangesNothingWhenAReadFails(t *testing.T) {
	src := &fakeSource{err: errors.New("subscriptions-api down")}
	mail := &fakeMail{rules: []stalwart.InboundThrottle{stockRule}}
	r := New(zap.NewNop(), Config{}, src, mail, nil)
	if _, err := r.RunOnce(context.Background()); err == nil || mail.applies != 0 || mail.reloads != 0 {
		t.Fatalf("source failure: err %v applies %d", err, mail.applies)
	}
	src.err, mail.listErr = nil, errors.New("stalwart down")
	if _, err := r.RunOnce(context.Background()); err == nil || mail.applies != 0 {
		t.Fatalf("mail failure: err %v applies %d", err, mail.applies)
	}
}

func TestRunOnceRetriesAFailedReloadEvenWithoutADiff(t *testing.T) {
	src := &fakeSource{list: []Mailbox{{Email: "a@b.co", PlanCode: "P", Limits: Limits{PerDay: 10}}}}
	mail := &fakeMail{reloadErr: errors.New("reload timeout")}
	r := New(zap.NewNop(), Config{}, src, mail, nil)
	if _, err := r.RunOnce(context.Background()); err == nil {
		t.Fatal("a failed reload must be an error")
	}
	mail.reloadErr = nil
	res, err := r.RunOnce(context.Background())
	if err != nil || !res.Reloaded || mail.reloads != 2 || mail.applies != 1 {
		t.Fatalf("retry must reload the saved rules: %+v err %v reloads %d applies %d", res, err, mail.reloads, mail.applies)
	}
	if res, _ := r.RunOnce(context.Background()); res.Reloaded {
		t.Fatal("once reloaded, no further reloads")
	}
}

func TestNextBacksOffThenGivesUpUntilTheInterval(t *testing.T) {
	r := New(zap.NewNop(), Config{Interval: time.Hour, RetryBase: time.Second, RetryCap: 4 * time.Second, MaxAttempts: 3}, nil, nil, nil)
	boom := errors.New("boom")
	wait, f := r.next(boom, 0)
	if f != 1 || wait < 500*time.Millisecond || wait > time.Second {
		t.Fatalf("first failure: wait %v failures %d", wait, f)
	}
	wait, f = r.next(boom, f)
	if f != 2 || wait > 2*time.Second {
		t.Fatalf("second failure: wait %v failures %d", wait, f)
	}
	wait, f = r.next(boom, f)
	if f != 0 || wait != time.Hour {
		t.Fatalf("give-up: wait %v failures %d, want the interval and a reset", wait, f)
	}
	if wait, f = r.next(nil, 2); f != 0 || wait != time.Hour {
		t.Fatalf("success: wait %v failures %d", wait, f)
	}
}

func TestRunReconcilesOnStartAndAfterNotify(t *testing.T) {
	src := &fakeSource{}
	mail := &fakeMail{}
	r := New(zap.NewNop(), Config{Interval: time.Hour, StartDelay: time.Millisecond, Debounce: 50 * time.Millisecond}, src, mail, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()

	waitFor(t, func() bool { return src.count() == 1 })
	r.Notify()
	r.Notify() // coalesced with the first
	waitFor(t, func() bool { return src.count() == 2 })
	time.Sleep(100 * time.Millisecond)
	if src.count() != 2 {
		t.Fatalf("two notifies must make one run, got %d runs", src.count())
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not stop on cancel")
	}
}

func TestNotifyDuringBackoffDoesNotCutItShort(t *testing.T) {
	src := &fakeSource{err: errors.New("down")}
	r := New(zap.NewNop(), Config{Interval: time.Hour, StartDelay: time.Millisecond, RetryBase: time.Hour, RetryCap: time.Hour}, src, &fakeMail{}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.Run(ctx)
	waitFor(t, func() bool { return src.count() == 1 })
	for i := 0; i < 5; i++ {
		r.Notify()
		time.Sleep(5 * time.Millisecond)
	}
	if src.count() != 1 {
		t.Fatalf("a dependency in backoff was called %d times", src.count())
	}
}

func TestNotifyOnNilReconcilerIsSafe(t *testing.T) {
	var r *Reconciler
	r.Notify()
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestHTTPSourceRequestAndResponseShape(t *testing.T) {
	var gotPath, gotKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotKey = r.URL.Path, r.Header.Get("X-API-Key")
		// The exact body subscriptions-api's GetEmailSendingLimits writes.
		_ = json.NewEncoder(w).Encode(map[string]any{"mailboxes": []map[string]any{{
			"email": "jane@acme.co.ke", "plan_code": "EMAIL_LITE", "status": "ASSIGNED",
			"limits": map[string]any{"max_per_minute_sends": 10, "max_hourly_sends": 30, "max_daily_sends": 200, "max_recipients_per_day": 500},
		}}})
	}))
	defer srv.Close()
	list, err := NewHTTPSource(srv.URL+"/", "k").Mailboxes(context.Background())
	if err != nil || len(list) != 1 || list[0].Limits != lite || list[0].PlanCode != "EMAIL_LITE" {
		t.Fatalf("list %+v err %v", list, err)
	}
	if gotPath != "/api/v1/s2s/email/licenses/sending-limits" || gotKey != "k" {
		t.Fatalf("path %q key %q", gotPath, gotKey)
	}
}

func TestHTTPSourceFailures(t *testing.T) {
	for name, h := range map[string]http.HandlerFunc{
		"503":           func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) },
		"429":           func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(429) },
		"401":           func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(401) },
		"missing field": func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"error":"x"}`)) },
		"bad json":      func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{`)) },
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(h)
			defer srv.Close()
			if _, err := NewHTTPSource(srv.URL, "k").Mailboxes(context.Background()); err == nil {
				t.Fatal("want an error, which leaves the rules unchanged")
			} else if (name == "503" || name == "429") != errors.Is(err, ErrSourceUnavailable) {
				t.Fatalf("retryable classification wrong: %v", err)
			}
		})
	}
	// An empty list is a real answer (no licences), unlike a missing field.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"mailboxes":[]}`)) }))
	defer srv.Close()
	if list, err := NewHTTPSource(srv.URL, "k").Mailboxes(context.Background()); err != nil || len(list) != 0 {
		t.Fatalf("empty list %v err %v", list, err)
	}
}
