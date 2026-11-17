package supportinbound

import (
	"regexp"
	"strings"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// PlatformOwnerSegment is the object key segment used for the platform tenant's attachments.
const PlatformOwnerSegment = "platform"

// slugRe matches a tenant slug as auth-api issues them: lower case letters, digits and hyphens.
var slugRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// reservedLocalParts on the forwarding domain are role or system addresses, never tenant slugs.
var reservedLocalParts = map[string]bool{
	"postmaster": true, "abuse": true, "hostmaster": true, "webmaster": true,
	"mailer-daemon": true, "ingest": true, "no-reply": true, "noreply": true,
}

// Routing maps the address a message was delivered to onto a tenant.
type Routing struct {
	// Domain is the forwarding domain, e.g. support.codevertexafrica.com: <slug>@Domain.
	Domain string
	// PlatformAddress is the platform tenant's own mailbox, e.g. support@codevertexafrica.com.
	PlatformAddress string
	// PlatformSlug is the platform tenant's slug, e.g. codevertex.
	PlatformSlug string
}

// TenantFor returns the tenant slug for one recipient address and whether it is the platform
// tenant. ok is false when the address belongs to neither the forwarding domain nor the platform
// mailbox, or when its local part is not a valid slug.
func (r Routing) TenantFor(address string) (slug string, platform bool, ok bool) {
	addr := strings.ToLower(strings.TrimSpace(address))
	if addr == "" {
		return "", false, false
	}
	if pa := strings.ToLower(strings.TrimSpace(r.PlatformAddress)); pa != "" && addr == pa {
		return r.PlatformSlug, true, r.PlatformSlug != ""
	}
	local, domain, found := strings.Cut(addr, "@")
	if !found || domain != strings.ToLower(strings.TrimSpace(r.Domain)) {
		return "", false, false
	}
	// Plus addressing (acme+billing@...) still belongs to acme.
	local, _, _ = strings.Cut(local, "+")
	if !slugRe.MatchString(local) || reservedLocalParts[local] {
		return "", false, false
	}
	if local == strings.ToLower(r.PlatformSlug) {
		return local, true, true
	}
	return local, false, true
}

// Resolve picks the address the message was delivered to and its tenant. It looks at the
// envelope headers first (Delivered-To, X-Original-To), then To and Cc, and finally the polled
// mailbox itself, so the platform mailbox maps even when the visible To is a list or an alias.
func (r Routing) Resolve(e stalwart.InboundEmail, mailbox string) (recipient, slug string, platform, ok bool) {
	candidates := make([]string, 0, 8)
	candidates = append(candidates, splitHeaderAddresses(e.DeliveredTo)...)
	candidates = append(candidates, splitHeaderAddresses(e.XOriginalTo)...)
	for _, a := range e.To {
		candidates = append(candidates, a.Email)
	}
	for _, a := range e.Cc {
		candidates = append(candidates, a.Email)
	}
	candidates = append(candidates, mailbox)
	box := strings.ToLower(strings.TrimSpace(mailbox))
	for _, c := range candidates {
		s, p, good := r.TenantFor(c)
		if !good {
			continue
		}
		// The polled mailbox only names a tenant when it is the platform mailbox. A dedicated
		// ingest account on the forwarding domain (ingest@support...) is not a tenant slug.
		if strings.ToLower(strings.TrimSpace(c)) == box && !p {
			continue
		}
		return strings.ToLower(strings.TrimSpace(c)), s, p, true
	}
	return "", "", false, false
}

// OwnerSegment is the tenant part of an attachment key: the slug, or "platform".
func OwnerSegment(slug string, platform bool) string {
	if platform {
		return PlatformOwnerSegment
	}
	return slug
}

// splitHeaderAddresses reads bare or angle-bracketed addresses from a raw header value.
func splitHeaderAddresses(v string) []string {
	var out []string
	for _, part := range strings.FieldsFunc(v, func(r rune) bool { return r == ',' || r == '\n' }) {
		part = strings.TrimSpace(part)
		if i := strings.LastIndex(part, "<"); i >= 0 {
			part = strings.TrimSuffix(part[i+1:], ">")
		}
		if strings.Contains(part, "@") {
			out = append(out, strings.TrimSpace(part))
		}
	}
	return out
}
