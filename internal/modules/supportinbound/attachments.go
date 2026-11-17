package supportinbound

import (
	"context"
	"fmt"
	"path"
	"regexp"
	"strings"

	"github.com/Bengo-Hub/httpware/objectstore"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// Attachment limits for one inbound message.
const (
	MaxAttachmentBytes = 20 << 20 // 20 MB each
	MaxAttachments     = 10
)

// StoreService is the first key segment of every stored attachment.
const StoreService = "support-inbound"

// MediaTypeInboundMail is the private objectstore media type for inbound support attachments.
// The mail was already scanned by the ClamAV milter at SMTP time (an infected message is refused
// before delivery), so the store does not scan again. Any content type is accepted: customers
// send whatever they have.
const MediaTypeInboundMail = "inbound-mail"

// RegisterMediaType adds the inbound mail media type to objectstore. Call once at startup.
func RegisterMediaType() {
	objectstore.Register(objectstore.MediaType{
		Name:     MediaTypeInboundMail,
		MaxBytes: MaxAttachmentBytes,
		Scan:     objectstore.ScanSkip,
	})
}

// BlobStore is the part of *objectstore.Store the reader uses.
type BlobStore interface {
	Key(owner objectstore.Owner, mediaType string, parts ...string) (string, error)
	Put(ctx context.Context, key string, data []byte, contentType string) error
}

// AttachmentRef is one stored attachment as carried on the event.
type AttachmentRef struct {
	Key         string `json:"key"`
	Filename    string `json:"filename"`
	ContentType string `json:"content_type"`
	Size        int64  `json:"size"`
}

// PlanAttachments picks the attachments to copy: real attachments only (inline images with a
// content id are part of the HTML body), each at most MaxAttachmentBytes, at most MaxAttachments.
// It returns the picks and how many were left out.
func PlanAttachments(parts []stalwart.BodyPart) (keep []stalwart.BodyPart, skipped int) {
	for _, p := range parts {
		if p.BlobID == "" || (p.CID != "" && !strings.EqualFold(p.Disposition, "attachment")) {
			continue
		}
		if p.Size <= 0 || p.Size > MaxAttachmentBytes || len(keep) >= MaxAttachments {
			skipped++
			continue
		}
		keep = append(keep, p)
	}
	return keep, skipped
}

var unsafeName = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// SafeFilename turns an attachment name into one key segment: letters, digits, dot, dash and
// underscore only, prefixed with its position so two files with the same name never collide.
func SafeFilename(index int, name string) string {
	base := path.Base(strings.ReplaceAll(strings.TrimSpace(name), "\\", "/"))
	if base == "." || base == "/" {
		base = ""
	}
	base = strings.Trim(unsafeName.ReplaceAllString(base, "_"), "._-")
	base = strings.ReplaceAll(base, "..", "_")
	if base == "" {
		base = "attachment"
	}
	if len(base) > 100 {
		ext := path.Ext(base)
		if len(ext) > 12 {
			ext = ""
		}
		base = base[:100-len(ext)] + ext
	}
	return fmt.Sprintf("%02d-%s", index+1, base)
}

// AttachmentKey builds support-inbound/<tenant or platform>/inbound-mail/<message key>/<file>.
// objectstore requires the media type segment after the owner, so it sits between the tenant and
// the message key.
func AttachmentKey(store BlobStore, ownerSegment, messageKey, filename string) (string, error) {
	return store.Key(objectstore.Owner{TenantID: ownerSegment}, MediaTypeInboundMail, messageKey, filename)
}
