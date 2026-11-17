package supportinbound

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/Bengo-Hub/httpware/richtext"
	sharedevents "github.com/Bengo-Hub/shared-events"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// Event naming. The subject is email.inbound.support, which the "subscription" JetStream stream
// already captures through its email.> wildcard (subscriptions-api RequiredSubjects). A second
// stream cannot claim a subject an existing stream covers, so this event lives there, next to the
// email.license.* and email.mailbox.* events.
const (
	EventAggregate = "email"
	EventType      = "inbound.support"
	EventSubject   = EventAggregate + "." + EventType
	EventStream    = "subscription"
)

// MaxBodyChars caps text and html on the event so one message stays well under the NATS
// max_payload (1 MB by default). A longer body is cut; the full message stays in the mailbox.
const MaxBodyChars = 256 << 10

// eventNamespace makes event ids deterministic per message, so JetStream's duplicate window
// (Nats-Msg-Id) drops a second publish of the same message.
var eventNamespace = uuid.MustParse("6f1c9a52-3e0b-4b8e-9d55-2c1f7f0b8a11")

// Publisher sends one event.
type Publisher interface {
	Publish(ctx context.Context, ev *sharedevents.Event) error
}

// JetStreamPublisher publishes with the shared event headers and waits for the stream's ack.
type JetStreamPublisher struct {
	JS nats.JetStreamContext
}

// Publish implements Publisher.
func (p JetStreamPublisher) Publish(ctx context.Context, ev *sharedevents.Event) error {
	data, err := ev.ToJSON()
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}
	msg := &nats.Msg{Subject: ev.Subject(), Data: data, Header: sharedevents.EventHeaders(ev)}
	if _, err := p.JS.PublishMsg(msg, nats.Context(ctx)); err != nil {
		return fmt.Errorf("publish %s: %w", ev.Subject(), err)
	}
	return nil
}

// BuildEvent turns one message into the email.inbound.support event.
func BuildEvent(e stalwart.InboundEmail, dedupeKey, recipient, tenantSlug string, attachments []AttachmentRef) *sharedevents.Event {
	var fromEmail, fromName string
	if len(e.From) > 0 {
		fromEmail = strings.ToLower(strings.TrimSpace(e.From[0].Email))
		fromName = strings.TrimSpace(e.From[0].Name)
	}
	if attachments == nil {
		attachments = []AttachmentRef{}
	}
	atts := make([]map[string]any, 0, len(attachments))
	for _, a := range attachments {
		atts = append(atts, map[string]any{
			"key": a.Key, "filename": a.Filename, "content_type": a.ContentType, "size": a.Size,
		})
	}
	payload := map[string]any{
		"message_id":  first(e.MessageID),
		"in_reply_to": first(e.InReplyTo),
		"references":  nonNil(e.References),
		"from_email":  fromEmail,
		"from_name":   fromName,
		"to":          addresses(e.To),
		"cc":          addresses(e.Cc),
		"recipient":   recipient,
		"subject":     e.Subject,
		"text":        capChars(e.Text(), MaxBodyChars),
		"html":        capChars(richtext.Sanitize(e.HTML()), MaxBodyChars),
		"received_at": e.ReceivedAt,
		"attachments": atts,
	}
	id := uuid.NewSHA1(eventNamespace, []byte(dedupeKey))
	ev := sharedevents.NewEvent(EventType, EventAggregate, id, uuid.Nil, payload)
	ev.ID = id
	return ev.WithTenantSlug(tenantSlug)
}

func first(list []string) string {
	if len(list) == 0 {
		return ""
	}
	return list[0]
}

func nonNil(list []string) []string {
	if list == nil {
		return []string{}
	}
	return list
}

func addresses(list []stalwart.EmailAddress) []string {
	out := make([]string, 0, len(list))
	for _, a := range list {
		if v := strings.ToLower(strings.TrimSpace(a.Email)); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// capChars cuts s to at most n bytes without splitting a UTF-8 character.
func capChars(s string, n int) string {
	if len(s) <= n {
		return s
	}
	s = s[:n]
	// Drop at most one partial character left at the cut (a rune is at most 4 bytes).
	for i := 0; i < utf8.UTFMax && len(s) > 0; i++ {
		if r, size := utf8.DecodeLastRuneInString(s); r != utf8.RuneError || size != 1 {
			break
		}
		s = s[:len(s)-1]
	}
	return s
}
