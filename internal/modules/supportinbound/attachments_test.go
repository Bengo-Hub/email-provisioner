package supportinbound

import (
	"fmt"
	"strings"
	"testing"

	"github.com/Bengo-Hub/httpware/objectstore"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

func TestPlanAttachments(t *testing.T) {
	var parts []stalwart.BodyPart
	for i := 0; i < 12; i++ {
		parts = append(parts, stalwart.BodyPart{BlobID: fmt.Sprintf("b%d", i), Size: 1000, Name: "f.pdf", Disposition: "attachment"})
	}
	parts = append(parts,
		stalwart.BodyPart{BlobID: "big", Size: MaxAttachmentBytes + 1, Name: "huge.zip"},
		stalwart.BodyPart{BlobID: "inline", Size: 500, CID: "logo@x", Disposition: "inline"},
		stalwart.BodyPart{BlobID: "", Size: 10},
	)
	keep, skipped := PlanAttachments(parts)
	if len(keep) != MaxAttachments {
		t.Fatalf("kept %d, want %d", len(keep), MaxAttachments)
	}
	// 2 over the count cap and 1 over the size cap; the inline image and the blob-less part are
	// not attachments at all.
	if skipped != 3 {
		t.Fatalf("skipped %d, want 3", skipped)
	}

	exact, skipped := PlanAttachments([]stalwart.BodyPart{{BlobID: "x", Size: MaxAttachmentBytes}})
	if len(exact) != 1 || skipped != 0 {
		t.Fatalf("a file of exactly the cap must be kept, got %d kept %d skipped", len(exact), skipped)
	}
}

func TestSafeFilename(t *testing.T) {
	cases := map[string]string{
		"invoice.pdf":            "01-invoice.pdf",
		"../../etc/passwd":       "01-passwd", // path traversal fixture, secret-scan:allow
		`C:\Users\me\photo.JPG`:  "01-photo.JPG",
		"my report (final).docx": "01-my_report_final_.docx",
		"":                       "01-attachment",
		"...":                    "01-attachment",
	}
	for in, want := range cases {
		if got := SafeFilename(0, in); got != want {
			t.Errorf("SafeFilename(%q) = %q, want %q", in, got, want)
		}
	}
	long := strings.Repeat("a", 300) + ".pdf"
	got := SafeFilename(9, long)
	if !strings.HasPrefix(got, "10-") || !strings.HasSuffix(got, ".pdf") || len(got) > 110 {
		t.Fatalf("long name not capped: %q (%d)", got, len(got))
	}
}

func TestAttachmentKey(t *testing.T) {
	RegisterMediaType()
	store, err := objectstore.New(StoreService, objectstore.Config{LocalRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	key, err := AttachmentKey(store, "acme", "0123abcd", SafeFilename(0, "a.pdf"))
	if err != nil {
		t.Fatal(err)
	}
	if want := "support-inbound/acme/inbound-mail/0123abcd/01-a.pdf"; key != want {
		t.Fatalf("key = %q, want %q", key, want)
	}
	if _, err := AttachmentKey(store, PlatformOwnerSegment, "0123abcd", "01-a.pdf"); err != nil {
		t.Fatalf("platform key: %v", err)
	}
	if _, err := AttachmentKey(store, "../x", "0123abcd", "01-a.pdf"); err == nil {
		t.Fatal("expected an invalid owner to be refused")
	}
}
