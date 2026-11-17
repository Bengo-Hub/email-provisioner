package supportinbound

import (
	"strings"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// Skip reasons. A skipped message is marked seen and never published, so it never opens a ticket.
const (
	SkipAutoSubmitted = "auto_submitted"
	SkipAutoReply     = "auto_reply"
	SkipBulk          = "bulk_precedence"
	SkipBounce        = "bounce"
	SkipNoReplySender = "no_reply_sender"
	SkipSpam          = "spam"
	SkipLoop          = "own_address"
)

// noReplyLocalParts are sender local parts that never expect an answer.
var noReplyLocalParts = map[string]bool{
	"no-reply": true, "noreply": true, "do-not-reply": true, "donotreply": true, "no_reply": true,
}

// bounceLocalParts are senders that only ever send delivery reports.
var bounceLocalParts = map[string]bool{"mailer-daemon": true}

// SkipReason says why a message must not become a ticket, or "" when it should be published.
// ownDomains lists domains whose senders are this platform itself (the support forwarding domain),
// so a reply the platform sent into its own inbox never loops back as a new ticket.
func SkipReason(e stalwart.InboundEmail, ownDomains ...string) string {
	if v := norm(e.AutoSubmitted); v != "" && v != "no" {
		return SkipAutoSubmitted
	}
	if norm(e.XAutoreply) != "" || norm(e.XAutorespond) != "" {
		return SkipAutoReply
	}
	switch norm(e.Precedence) {
	case "bulk", "junk", "list", "auto_reply":
		return SkipBulk
	}
	if isBounce(e) {
		return SkipBounce
	}
	if isSpam(e) {
		return SkipSpam
	}
	from := firstAddress(e.From)
	local, domain, _ := strings.Cut(from, "@")
	if noReplyLocalParts[local] {
		return SkipNoReplySender
	}
	for _, d := range ownDomains {
		if d = strings.ToLower(strings.TrimSpace(d)); d != "" && domain == d {
			return SkipLoop
		}
	}
	return ""
}

// isBounce matches delivery status notifications: a multipart/report of report-type
// delivery-status, a MAILER-DAEMON sender, or the null return path a DSN is sent with.
func isBounce(e stalwart.InboundEmail) bool {
	ct := norm(e.ContentType)
	if strings.HasPrefix(ct, "multipart/report") && strings.Contains(ct, "delivery-status") {
		return true
	}
	local, _, _ := strings.Cut(firstAddress(e.From), "@")
	if bounceLocalParts[local] {
		return true
	}
	return strings.TrimSpace(e.ReturnPath) == "<>"
}

// isSpam reads Stalwart's spam verdict header ("Yes, score=...") and the $junk keyword.
func isSpam(e stalwart.InboundEmail) bool {
	if strings.HasPrefix(norm(e.SpamStatus), "yes") {
		return true
	}
	return e.Keywords["$junk"]
}

func firstAddress(list []stalwart.EmailAddress) string {
	if len(list) == 0 {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(list[0].Email))
}

func norm(s string) string { return strings.ToLower(strings.TrimSpace(s)) }
