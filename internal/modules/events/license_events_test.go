package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	sharedevents "github.com/Bengo-Hub/shared-events"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

type fakeMailbox struct {
	createErr     error
	creates       int
	reactivateErr error
	reactivated   []string
	sent          []string // recipient of each system email
}

func (f *fakeMailbox) CreateMailbox(context.Context, stalwart.MailboxSpec) (string, error) {
	f.creates++
	return "", f.createErr
}
func (f *fakeMailbox) UpdateQuota(context.Context, string, int64) error { return nil }
func (f *fakeMailbox) SuspendMailbox(context.Context, string) error     { return nil }
func (f *fakeMailbox) ReactivateMailbox(_ context.Context, email string) (string, error) {
	f.reactivated = append(f.reactivated, email)
	if f.reactivateErr != nil {
		return "", f.reactivateErr
	}
	return "fresh-random-secret", nil
}
func (f *fakeMailbox) ArchiveMailbox(context.Context, string) error { return nil }
func (f *fakeMailbox) SendSystemEmail(_ context.Context, _, to, _, _ string) error {
	f.sent = append(f.sent, to)
	return nil
}

type fakeMsg struct {
	delivered uint64
	acks      int
	naks      []time.Duration
}

func (m *fakeMsg) Ack(...nats.AckOpt) error { m.acks++; return nil }
func (m *fakeMsg) NakWithDelay(d time.Duration, _ ...nats.AckOpt) error {
	m.naks = append(m.naks, d)
	return nil
}
func (m *fakeMsg) InProgress(...nats.AckOpt) error { return nil }
func (m *fakeMsg) Metadata() (*nats.MsgMetadata, error) {
	return &nats.MsgMetadata{NumDelivered: m.delivered}, nil
}

type published struct {
	subject string
	payload map[string]any
}

func newTestHandler(mb mailboxAPI) (*Handler, *[]published) {
	var out []published
	h := &Handler{log: zap.NewNop(), stalwart: mb}
	h.publish = func(subject string, data []byte) error {
		ev, err := sharedevents.FromJSON(data)
		if err != nil {
			return err
		}
		out = append(out, published{subject: subject, payload: ev.Payload})
		return nil
	}
	return h, &out
}

func assignedEvent(t *testing.T) (*sharedevents.Event, []byte) {
	t.Helper()
	ev := sharedevents.NewEvent("license.assigned", "email", uuid.New(), uuid.New(), map[string]any{
		"assigned_to_email": "jane@acme.example",
		"domain":            "acme.example",
	})
	data, err := ev.ToJSON()
	if err != nil {
		t.Fatal(err)
	}
	return ev, data
}

func TestLicenseFailureIsNakedWithBackoffBeforeLastAttempt(t *testing.T) {
	h, out := newTestHandler(&fakeMailbox{createErr: errors.New("stalwart 503")})
	_, data := assignedEvent(t)

	for attempt := uint64(1); attempt < licenseMaxDeliver; attempt++ {
		m := &fakeMsg{delivered: attempt}
		h.onLicenseMsg(m, data)
		if m.acks != 0 || len(m.naks) != 1 {
			t.Fatalf("attempt %d: acks %d naks %d, want a single delayed nak", attempt, m.acks, len(m.naks))
		}
		if m.naks[0] <= 0 || m.naks[0] > licenseRetryCap {
			t.Fatalf("attempt %d: nak delay %v outside (0, %v]", attempt, m.naks[0], licenseRetryCap)
		}
	}
	if len(*out) != 0 {
		t.Fatalf("nothing should be published before the last attempt, got %v", *out)
	}
}

func TestLicenseLastAttemptIsDeadLetteredAndAcked(t *testing.T) {
	h, out := newTestHandler(&fakeMailbox{createErr: errors.New("stalwart 503")})
	ev, data := assignedEvent(t)

	m := &fakeMsg{delivered: licenseMaxDeliver}
	h.onLicenseMsg(m, data)

	if m.acks != 1 || len(m.naks) != 0 {
		t.Fatalf("last attempt: acks %d naks %d, want acked without nak", m.acks, len(m.naks))
	}
	if len(*out) != 2 {
		t.Fatalf("want a dead letter and a provision_failed event, got %d", len(*out))
	}
	dl := (*out)[0]
	if dl.subject != licenseDeadLetterSubject {
		t.Fatalf("dead letter subject %q", dl.subject)
	}
	if dl.payload["original_event_id"] != ev.ID.String() || dl.payload["original_event_type"] != "license.assigned" {
		t.Fatalf("dead letter does not identify the event: %v", dl.payload)
	}
	if dl.payload["error"] == "" || dl.payload["email"] != "jane@acme.example" {
		t.Fatalf("dead letter missing reason or email: %v", dl.payload)
	}
	var orig map[string]any
	if s, _ := dl.payload["original_event"].(string); json.Unmarshal([]byte(s), &orig) != nil {
		t.Fatalf("dead letter original_event is not the event JSON: %v", dl.payload["original_event"])
	}
	if (*out)[1].subject != "email.mailbox.provision_failed" {
		t.Fatalf("second publish %q, want provision_failed", (*out)[1].subject)
	}
}

func TestLicenseSuccessAndBadPayloadAreAcked(t *testing.T) {
	mb := &fakeMailbox{}
	h, out := newTestHandler(mb)
	_, data := assignedEvent(t)

	ok := &fakeMsg{delivered: 1}
	h.onLicenseMsg(ok, data)
	if ok.acks != 1 || len(ok.naks) != 0 || mb.creates != 1 {
		t.Fatalf("success: acks %d naks %d creates %d", ok.acks, len(ok.naks), mb.creates)
	}

	bad := &fakeMsg{delivered: 1}
	h.onLicenseMsg(bad, []byte("not json"))
	if bad.acks != 1 || len(bad.naks) != 0 {
		t.Fatalf("bad payload: acks %d naks %d, want acked once", bad.acks, len(bad.naks))
	}
	if len(*out) != 0 {
		t.Fatalf("no events expected, got %v", *out)
	}
}

func TestIsNoMailbox(t *testing.T) {
	if !isNoMailbox(errors.Join(stalwart.ErrDomainNotFound)) {
		t.Fatal("unknown domain means no mailbox")
	}
	if !isNoMailbox(errors.New("account jane@acme.example not found in Stalwart")) {
		t.Fatal("unknown account means no mailbox")
	}
	if isNoMailbox(errors.New("jmap x:Account/set returned HTTP 503")) {
		t.Fatal("a server error is not a missing mailbox")
	}
}

func reactivatedEvent(t *testing.T, notify string) []byte {
	t.Helper()
	ev := sharedevents.NewEvent("license.reactivated", "email", uuid.New(), uuid.New(), map[string]any{
		"assigned_to_email": "jane@acme.example",
		"domain":            "acme.example",
		"notify_email":      notify,
	})
	data, err := ev.ToJSON()
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestLicenseReactivatedReenablesMailboxAndSendsPasswordLink(t *testing.T) {
	mb := &fakeMailbox{}
	h, out := newTestHandler(mb)
	h.tokenSecret, h.mailUIBaseURL, h.fromEmail = "test-signing-key", "https://mail.example", "no-reply@example"

	m := &fakeMsg{delivered: 1}
	h.onLicenseMsg(m, reactivatedEvent(t, "admin@acme.example"))

	if m.acks != 1 || len(m.naks) != 0 {
		t.Fatalf("acks %d naks %d, want acked", m.acks, len(m.naks))
	}
	if len(mb.reactivated) != 1 || mb.reactivated[0] != "jane@acme.example" {
		t.Fatalf("ReactivateMailbox calls %v", mb.reactivated)
	}
	if len(mb.sent) != 1 || mb.sent[0] != "admin@acme.example" {
		t.Fatalf("password link sent to %v, want the notify address", mb.sent)
	}
	if len(*out) != 1 || (*out)[0].subject != "email.mailbox.reactivated" {
		t.Fatalf("want one email.mailbox.reactivated event, got %v", *out)
	}
}

func TestLicenseReactivatedFailureRetriesThenDeadLetters(t *testing.T) {
	mb := &fakeMailbox{reactivateErr: errors.New("stalwart 503")}
	h, out := newTestHandler(mb)
	data := reactivatedEvent(t, "")

	m := &fakeMsg{delivered: 1}
	h.onLicenseMsg(m, data)
	if m.acks != 0 || len(m.naks) != 1 || m.naks[0] <= 0 || m.naks[0] > licenseRetryCap {
		t.Fatalf("first failure: acks %d naks %v, want one delayed nak", m.acks, m.naks)
	}

	last := &fakeMsg{delivered: licenseMaxDeliver}
	h.onLicenseMsg(last, data)
	if last.acks != 1 || len(last.naks) != 0 {
		t.Fatalf("last attempt: acks %d naks %d, want dead-lettered and acked", last.acks, len(last.naks))
	}
	if len(*out) != 1 || (*out)[0].subject != licenseDeadLetterSubject {
		t.Fatalf("want exactly one dead letter, got %v", *out)
	}
}

func TestLicenseReactivatedWithNoMailboxIsAckedWithoutRetry(t *testing.T) {
	mb := &fakeMailbox{reactivateErr: fmt.Errorf("%w: acme.example", stalwart.ErrDomainNotFound)}
	h, out := newTestHandler(mb)

	m := &fakeMsg{delivered: 1}
	h.onLicenseMsg(m, reactivatedEvent(t, "admin@acme.example"))
	if m.acks != 1 || len(m.naks) != 0 {
		t.Fatalf("acks %d naks %d, want acked: retrying cannot create the mailbox", m.acks, len(m.naks))
	}
	if len(mb.sent) != 0 || len(*out) != 0 {
		t.Fatalf("nothing should be sent or published, got mails %v events %v", mb.sent, *out)
	}
}
