package events

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	sharedevents "github.com/Bengo-Hub/shared-events"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

type fakeMailbox struct {
	createErr error
	creates   int
}

func (f *fakeMailbox) CreateMailbox(context.Context, stalwart.MailboxSpec) (string, error) {
	f.creates++
	return "", f.createErr
}
func (f *fakeMailbox) UpdateQuota(context.Context, string, int64) error { return nil }
func (f *fakeMailbox) SuspendMailbox(context.Context, string) error     { return nil }
func (f *fakeMailbox) ArchiveMailbox(context.Context, string) error     { return nil }
func (f *fakeMailbox) SendSystemEmail(context.Context, string, string, string, string) error {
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
