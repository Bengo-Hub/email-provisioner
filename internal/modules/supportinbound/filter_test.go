package supportinbound

import (
	"testing"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

func customer() stalwart.InboundEmail {
	return stalwart.InboundEmail{
		ID:      "e1",
		From:    []stalwart.EmailAddress{{Name: "Jane", Email: "jane@example.com"}},
		To:      []stalwart.EmailAddress{{Email: "acme@support.codevertexafrica.com"}},
		Subject: "My order",
	}
}

func TestSkipReason(t *testing.T) {
	cases := []struct {
		name string
		mod  func(e *stalwart.InboundEmail)
		want string
	}{
		{"plain customer mail", func(e *stalwart.InboundEmail) {}, ""},
		{"auto-submitted no is a person", func(e *stalwart.InboundEmail) { e.AutoSubmitted = "no" }, ""},
		{"auto-submitted auto-replied", func(e *stalwart.InboundEmail) { e.AutoSubmitted = "auto-replied" }, SkipAutoSubmitted},
		{"auto-submitted auto-generated", func(e *stalwart.InboundEmail) { e.AutoSubmitted = " Auto-Generated " }, SkipAutoSubmitted},
		{"x-autoreply", func(e *stalwart.InboundEmail) { e.XAutoreply = "yes" }, SkipAutoReply},
		{"x-autorespond", func(e *stalwart.InboundEmail) { e.XAutorespond = "vacation" }, SkipAutoReply},
		{"precedence bulk", func(e *stalwart.InboundEmail) { e.Precedence = "bulk" }, SkipBulk},
		{"precedence auto_reply", func(e *stalwart.InboundEmail) { e.Precedence = "auto_reply" }, SkipBulk},
		{"dsn report", func(e *stalwart.InboundEmail) {
			e.ContentType = `multipart/report; report-type=delivery-status; boundary="x"`
		}, SkipBounce},
		{"mailer-daemon sender", func(e *stalwart.InboundEmail) {
			e.From = []stalwart.EmailAddress{{Email: "MAILER-DAEMON@mx.example.com"}}
		}, SkipBounce},
		{"null return path", func(e *stalwart.InboundEmail) { e.ReturnPath = "<>" }, SkipBounce},
		{"other multipart/report is kept", func(e *stalwart.InboundEmail) {
			e.ContentType = "multipart/report; report-type=disposition-notification"
		}, ""},
		{"spam verdict", func(e *stalwart.InboundEmail) { e.SpamStatus = "Yes, score=9.1" }, SkipSpam},
		{"ham verdict", func(e *stalwart.InboundEmail) { e.SpamStatus = "No, score=0.4" }, ""},
		{"junk keyword", func(e *stalwart.InboundEmail) { e.Keywords = map[string]bool{"$junk": true} }, SkipSpam},
		{"no-reply sender", func(e *stalwart.InboundEmail) {
			e.From = []stalwart.EmailAddress{{Email: "no-reply@shop.example"}}
		}, SkipNoReplySender},
		{"own forwarding domain sender", func(e *stalwart.InboundEmail) {
			e.From = []stalwart.EmailAddress{{Email: "acme@support.codevertexafrica.com"}}
		}, SkipLoop},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := customer()
			tc.mod(&e)
			if got := SkipReason(e, "support.codevertexafrica.com"); got != tc.want {
				t.Fatalf("SkipReason = %q, want %q", got, tc.want)
			}
		})
	}
}
