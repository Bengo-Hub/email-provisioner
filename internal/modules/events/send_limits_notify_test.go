package events

import (
	"errors"
	"testing"

	sharedevents "github.com/Bengo-Hub/shared-events"
	"github.com/google/uuid"
)

type countNotifier struct{ n int }

func (c *countNotifier) Notify() { c.n++ }

func eventData(t *testing.T, eventType string) []byte {
	t.Helper()
	ev := sharedevents.NewEvent(eventType, "email", uuid.New(), uuid.New(), map[string]any{
		"assigned_to_email": "jane@acme.example", "domain": "acme.example", "storage_quota_gb": 2,
	})
	data, err := ev.ToJSON()
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestSendLimitsNotifiedAfterEachHandledLicenceChange(t *testing.T) {
	for _, typ := range []string{"license.assigned", "license.upgraded", "license.unassigned", "license.suspended",
		"license.reactivated", "license.expired", "license.ASSIGNED"} {
		h, _ := newTestHandler(&fakeMailbox{})
		n := &countNotifier{}
		h.SetSendLimitsNotifier(n)
		m := &fakeMsg{delivered: 1}
		h.onLicenseMsg(m, eventData(t, typ))
		if m.acks != 1 || n.n != 1 {
			t.Fatalf("%s: acks %d notifies %d, want 1 and 1", typ, m.acks, n.n)
		}
	}
}

func TestSendLimitsNotNotifiedWhileRetrying(t *testing.T) {
	h, _ := newTestHandler(&fakeMailbox{createErr: errors.New("stalwart 503")})
	n := &countNotifier{}
	h.SetSendLimitsNotifier(n)
	m := &fakeMsg{delivered: 1}
	h.onLicenseMsg(m, eventData(t, "license.assigned"))
	if len(m.naks) != 1 || n.n != 0 {
		t.Fatalf("naks %d notifies %d: a retried event must not reconcile yet", len(m.naks), n.n)
	}
}

func TestSendLimitsNotifiedWhenTheEventIsDeadLettered(t *testing.T) {
	// The give-up path: the mailbox call failed for good, but the licence changed in
	// subscriptions-api, which is where the limits come from.
	h, out := newTestHandler(&fakeMailbox{createErr: errors.New("stalwart 503")})
	n := &countNotifier{}
	h.SetSendLimitsNotifier(n)
	m := &fakeMsg{delivered: licenseMaxDeliver}
	h.onLicenseMsg(m, eventData(t, "license.assigned"))
	if m.acks != 1 || n.n != 1 || len(*out) == 0 || (*out)[0].subject != licenseDeadLetterSubject {
		t.Fatalf("acks %d notifies %d published %v", m.acks, n.n, *out)
	}
}

func TestSendLimitsNotNotifiedForBadPayloadsOrOtherEvents(t *testing.T) {
	h, _ := newTestHandler(&fakeMailbox{})
	n := &countNotifier{}
	h.SetSendLimitsNotifier(n)
	h.onLicenseMsg(&fakeMsg{delivered: 1}, []byte("not json"))
	h.onLicenseMsg(&fakeMsg{delivered: 1}, eventData(t, "license.renewal_due"))
	if n.n != 0 {
		t.Fatalf("notifies %d", n.n)
	}
	// No notifier wired: handling still works.
	h2, _ := newTestHandler(&fakeMailbox{})
	m := &fakeMsg{delivered: 1}
	h2.onLicenseMsg(m, eventData(t, "license.assigned"))
	if m.acks != 1 {
		t.Fatal("handler without a notifier must still ack")
	}
}
