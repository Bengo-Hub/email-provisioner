package supportinbound

import (
	"testing"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

var testRouting = Routing{
	Domain:          "support.codevertexafrica.com",
	PlatformAddress: "support@codevertexafrica.com",
	PlatformSlug:    "codevertex",
}

func TestTenantFor(t *testing.T) {
	cases := []struct {
		addr         string
		slug         string
		platform, ok bool
	}{
		{"acme@support.codevertexafrica.com", "acme", false, true},
		{"  ACME@Support.CodevertexAfrica.com ", "acme", false, true},
		{"acme+billing@support.codevertexafrica.com", "acme", false, true},
		{"support@codevertexafrica.com", "codevertex", true, true},
		{"codevertex@support.codevertexafrica.com", "codevertex", true, true},
		{"info@codevertexafrica.com", "", false, false},
		{"acme@example.com", "", false, false},
		{"postmaster@support.codevertexafrica.com", "", false, false},
		{"ingest@support.codevertexafrica.com", "", false, false},
		{"bad_slug!@support.codevertexafrica.com", "", false, false},
		{"", "", false, false},
	}
	for _, tc := range cases {
		slug, platform, ok := testRouting.TenantFor(tc.addr)
		if slug != tc.slug || platform != tc.platform || ok != tc.ok {
			t.Errorf("TenantFor(%q) = (%q, %v, %v), want (%q, %v, %v)", tc.addr, slug, platform, ok, tc.slug, tc.platform, tc.ok)
		}
	}
}

func TestResolve(t *testing.T) {
	t.Run("delivered-to wins over a tenant's own address in To", func(t *testing.T) {
		e := customer()
		e.To = []stalwart.EmailAddress{{Email: "help@acme.example"}}
		e.DeliveredTo = "acme@support.codevertexafrica.com"
		rcpt, slug, platform, ok := testRouting.Resolve(e, "ingest@support.codevertexafrica.com")
		if !ok || slug != "acme" || platform || rcpt != "acme@support.codevertexafrica.com" {
			t.Fatalf("got (%q, %q, %v, %v)", rcpt, slug, platform, ok)
		}
	})
	t.Run("platform mailbox maps through the polled account", func(t *testing.T) {
		e := customer()
		e.To = []stalwart.EmailAddress{{Email: "info@codevertexafrica.com"}}
		rcpt, slug, platform, ok := testRouting.Resolve(e, "support@codevertexafrica.com")
		if !ok || slug != "codevertex" || !platform || rcpt != "support@codevertexafrica.com" {
			t.Fatalf("got (%q, %q, %v, %v)", rcpt, slug, platform, ok)
		}
	})
	t.Run("ingest account alone names no tenant", func(t *testing.T) {
		e := customer()
		e.To = []stalwart.EmailAddress{{Email: "help@acme.example"}}
		if _, _, _, ok := testRouting.Resolve(e, "ingest@support.codevertexafrica.com"); ok {
			t.Fatal("expected no tenant")
		}
	})
	t.Run("angle bracket header value", func(t *testing.T) {
		e := customer()
		e.To = nil
		e.XOriginalTo = "Acme Support <acme@support.codevertexafrica.com>"
		if _, slug, _, ok := testRouting.Resolve(e, "ingest@support.codevertexafrica.com"); !ok || slug != "acme" {
			t.Fatalf("got slug %q ok %v", slug, ok)
		}
	})
}

func TestOwnerSegment(t *testing.T) {
	if got := OwnerSegment("acme", false); got != "acme" {
		t.Fatalf("got %q", got)
	}
	if got := OwnerSegment("codevertex", true); got != PlatformOwnerSegment {
		t.Fatalf("got %q", got)
	}
}
