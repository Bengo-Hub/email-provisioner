package supportinbound

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Bengo-Hub/httpware/objectstore"
	sharedevents "github.com/Bengo-Hub/shared-events"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

type fakeMail struct {
	emails    map[string]stalwart.InboundEmail
	seen      map[string]bool
	failSeen  int // MarkSeen fails this many times, like a crash between publish and seen
	failQuery int // QueryUnseen fails this many times, like Stalwart being down
	queries   int
	downloads int
}

func (f *fakeMail) AccountIDForEmail(context.Context, string) (string, error) { return "acc1", nil }
func (f *fakeMail) InboxID(context.Context, string) (string, error)           { return "inbox", nil }
func (f *fakeMail) QueryUnseen(_ context.Context, _, _ string, _ int) ([]string, error) {
	f.queries++
	if f.failQuery > 0 {
		f.failQuery--
		return nil, errors.New("stalwart unavailable")
	}
	var ids []string
	for id := range f.emails {
		if !f.seen[id] {
			ids = append(ids, id)
		}
	}
	return ids, nil
}
func (f *fakeMail) GetEmails(_ context.Context, _ string, ids []string) ([]stalwart.InboundEmail, error) {
	out := make([]stalwart.InboundEmail, 0, len(ids))
	for _, id := range ids {
		out = append(out, f.emails[id])
	}
	return out, nil
}
func (f *fakeMail) MarkSeen(_ context.Context, _ string, ids []string) error {
	if f.failSeen > 0 {
		f.failSeen--
		return errors.New("connection reset")
	}
	for _, id := range ids {
		f.seen[id] = true
	}
	return nil
}
func (f *fakeMail) DownloadBlob(_ context.Context, _, _, _, _ string, _ int64) ([]byte, error) {
	f.downloads++
	return []byte("%PDF-1.4 test"), nil
}

type fakeStore struct{ puts map[string]int }

func (s *fakeStore) Key(owner objectstore.Owner, mediaType string, parts ...string) (string, error) {
	return StoreService + "/" + owner.TenantID + "/" + mediaType + "/" + strings.Join(parts, "/"), nil
}
func (s *fakeStore) Put(_ context.Context, key string, _ []byte, _ string) error {
	s.puts[key]++
	return nil
}

type fakePub struct{ events []*sharedevents.Event }

func (p *fakePub) Publish(_ context.Context, ev *sharedevents.Event) error {
	p.events = append(p.events, ev)
	return nil
}

func direct(ctx context.Context, fn func(ctx context.Context) error) (bool, error) {
	return true, fn(ctx)
}

func newTestReader(mail *fakeMail, pub *fakePub, dedup Deduper) *Reader {
	return New(zap.NewNop(), Config{
		Accounts: []string{"ingest@support.codevertexafrica.com"},
		Interval: time.Minute,
		Routing:  testRouting,
	}, mail, &fakeStore{puts: map[string]int{}}, pub, dedup, direct)
}

func TestReaderPublishesOnceAcrossCrashBeforeSeen(t *testing.T) {
	e := customer()
	e.MessageID = []string{"abc@mail.example.com"}
	e.InReplyTo = []string{"tkt-1@codevertexafrica.com"}
	e.References = []string{"tkt-1@codevertexafrica.com"}
	e.DeliveredTo = "acme@support.codevertexafrica.com"
	e.HTMLBody = []stalwart.BodyPart{{PartID: "h"}}
	e.TextBody = []stalwart.BodyPart{{PartID: "t"}}
	e.BodyValues = map[string]stalwart.BodyValue{
		"h": {Value: `<p>Hello<script>alert(1)</script></p>`},
		"t": {Value: "Hello"},
	}
	e.Attachments = []stalwart.BodyPart{{BlobID: "b1", Size: 12, Name: "invoice.pdf", Type: "application/pdf", Disposition: "attachment"}}

	mail := &fakeMail{emails: map[string]stalwart.InboundEmail{"e1": e}, seen: map[string]bool{}, failSeen: 1}
	pub := &fakePub{}
	r := newTestReader(mail, pub, NewMemoryDeduper(time.Hour))

	r.Tick(context.Background()) // publishes, then marking seen fails
	if mail.seen["e1"] {
		t.Fatal("message should still be unseen after the failed MarkSeen")
	}
	// The failed MarkSeen put the mailbox in backoff; the next poll comes one interval later.
	later := time.Now().Add(time.Minute)
	r.now = func() time.Time { return later }
	r.Tick(context.Background()) // must not publish again
	if !mail.seen["e1"] {
		t.Fatal("message should be seen after the second tick")
	}
	if len(pub.events) != 1 {
		t.Fatalf("published %d events, want exactly 1", len(pub.events))
	}

	ev := pub.events[0]
	if ev.Subject() != EventSubject || ev.TenantSlug != "acme" {
		t.Fatalf("subject %q tenant %q", ev.Subject(), ev.TenantSlug)
	}
	p := ev.Payload
	if p["message_id"] != "abc@mail.example.com" || p["in_reply_to"] != "tkt-1@codevertexafrica.com" {
		t.Fatalf("threading fields wrong: %v", p)
	}
	if p["recipient"] != "acme@support.codevertexafrica.com" || p["from_email"] != "jane@example.com" || p["from_name"] != "Jane" {
		t.Fatalf("address fields wrong: %v", p)
	}
	if html, _ := p["html"].(string); strings.Contains(html, "script") {
		t.Fatalf("html not sanitised: %q", html)
	}
	atts, _ := p["attachments"].([]map[string]any)
	if len(atts) != 1 || !strings.HasPrefix(atts[0]["key"].(string), "support-inbound/acme/inbound-mail/") {
		t.Fatalf("attachments wrong: %v", p["attachments"])
	}
}

func TestReaderSkipsAutoReplyAndMarksSeen(t *testing.T) {
	e := customer()
	e.AutoSubmitted = "auto-replied"
	mail := &fakeMail{emails: map[string]stalwart.InboundEmail{"e1": e}, seen: map[string]bool{}}
	pub := &fakePub{}
	newTestReader(mail, pub, NewMemoryDeduper(time.Hour)).Tick(context.Background())
	if len(pub.events) != 0 || !mail.seen["e1"] || mail.downloads != 0 {
		t.Fatalf("auto reply: events %d seen %v downloads %d", len(pub.events), mail.seen["e1"], mail.downloads)
	}
}

func TestReaderLeavesMessageUnseenWhenDedupeIsDown(t *testing.T) {
	mail := &fakeMail{emails: map[string]stalwart.InboundEmail{"e1": customer()}, seen: map[string]bool{}}
	pub := &fakePub{}
	dedup := NewMemoryDeduper(time.Hour)
	dedup.Fail = true
	newTestReader(mail, pub, dedup).Tick(context.Background())
	if len(pub.events) != 0 || mail.seen["e1"] {
		t.Fatalf("with dedupe down nothing may be published or marked seen")
	}
}

func TestReaderBacksOffFailingMailboxAndResetsOnSuccess(t *testing.T) {
	mail := &fakeMail{emails: map[string]stalwart.InboundEmail{}, seen: map[string]bool{}, failQuery: 3}
	r := newTestReader(mail, &fakePub{}, NewMemoryDeduper(time.Hour))
	clock := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	r.now = func() time.Time { return clock }
	addr := r.cfg.Accounts[0]

	// Each failure skips the mailbox for a growing, capped time.
	var lastWait time.Duration
	for failure := 1; failure <= 3; failure++ {
		r.Tick(context.Background())
		if mail.queries != failure {
			t.Fatalf("failure %d: %d queries, want %d", failure, mail.queries, failure)
		}
		wait := r.backoffs[addr].until.Sub(clock)
		if r.backoffs[addr].failures != failure || wait <= 0 || wait > accountBackoffCap {
			t.Fatalf("failure %d: backoff %+v wait %v", failure, r.backoffs[addr], wait)
		}
		if failure > 1 && wait < lastWait/2 {
			t.Fatalf("failure %d: wait %v did not grow from %v", failure, wait, lastWait)
		}
		lastWait = wait

		// Still inside the backoff: the mailbox is skipped, Stalwart is not called.
		clock = clock.Add(wait - time.Second)
		r.Tick(context.Background())
		if mail.queries != failure {
			t.Fatalf("failure %d: polled during backoff", failure)
		}
		clock = clock.Add(time.Second)
	}

	// Past the backoff the poll succeeds and the backoff is cleared.
	r.Tick(context.Background())
	if mail.queries != 4 {
		t.Fatalf("want a poll after the backoff, queries %d", mail.queries)
	}
	if _, still := r.backoffs[addr]; still {
		t.Fatal("backoff should reset after a successful poll")
	}
	r.Tick(context.Background())
	if mail.queries != 5 {
		t.Fatalf("a healthy mailbox is polled every tick, queries %d", mail.queries)
	}
}

func TestReaderBackoffIsCapped(t *testing.T) {
	mail := &fakeMail{emails: map[string]stalwart.InboundEmail{}, seen: map[string]bool{}, failQuery: 1000}
	r := newTestReader(mail, &fakePub{}, NewMemoryDeduper(time.Hour))
	clock := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	r.now = func() time.Time { return clock }
	addr := r.cfg.Accounts[0]
	for i := 0; i < 20; i++ {
		r.Tick(context.Background())
		wait := r.backoffs[addr].until.Sub(clock)
		if wait > accountBackoffCap {
			t.Fatalf("wait %v above the cap", wait)
		}
		clock = clock.Add(wait)
	}
	if mail.queries != 20 {
		t.Fatalf("queries %d, want one per elapsed backoff", mail.queries)
	}
}

func TestDedupeKey(t *testing.T) {
	a := DedupeKey("<ABC@mail.example.com>", "acc1", "e1")
	b := DedupeKey("abc@mail.example.com", "acc2", "e9")
	if a != b {
		t.Fatal("the same Message-ID must give the same key whatever the account or JMAP id")
	}
	if DedupeKey("", "acc1", "e1") == DedupeKey("", "acc1", "e2") {
		t.Fatal("messages without a Message-ID must fall back to distinct JMAP ids")
	}
	if len(a) != 32 {
		t.Fatalf("key length %d", len(a))
	}
}

func TestMemoryDeduperTTL(t *testing.T) {
	now := time.Now()
	d := NewMemoryDeduper(time.Minute)
	d.now = func() time.Time { return now }
	ctx := context.Background()
	if ok, _ := d.Published(ctx, "k"); ok {
		t.Fatal("unexpected hit")
	}
	_ = d.MarkPublished(ctx, "k")
	if ok, _ := d.Published(ctx, "k"); !ok {
		t.Fatal("expected hit")
	}
	d.now = func() time.Time { return now.Add(2 * time.Minute) }
	if ok, _ := d.Published(ctx, "k"); ok {
		t.Fatal("expected the record to expire")
	}
}

func TestCapChars(t *testing.T) {
	s := strings.Repeat("é", 10) // 2 bytes each
	if got := capChars(s, 5); got != "éé" {
		t.Fatalf("capChars cut a character: %q", got)
	}
	if got := capChars("short", 100); got != "short" {
		t.Fatalf("got %q", got)
	}
}
