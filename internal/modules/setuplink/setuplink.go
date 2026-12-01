// Package setuplink mails a signed, time-limited "choose your password" link for a mailbox to an
// address its owner can already read. The licence consumer uses it when a mailbox is created or
// reactivated, and the admin routes use it when an administrator resets a password, so the link
// format and wording live in one place. The token matches mail-ui's src/lib/setup-token.ts.
package setuplink

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/bengobox/email-provisioner/internal/platform/token"
)

// TTL bounds how long a link stays valid: long enough to forward, short enough that an unused
// link is not a standing risk.
const TTL = 72 * time.Hour

// Kind picks the wording of the mail.
type Kind int

const (
	// Created is a freshly provisioned mailbox.
	Created Kind = iota
	// Reactivated is a mailbox whose suspension was lifted.
	Reactivated
	// Reset is a password an administrator reset.
	Reset
)

// ErrNotConfigured means PROVISIONING_TOKEN_SECRET is empty, so no link can be signed.
var ErrNotConfigured = errors.New("PROVISIONING_TOKEN_SECRET is not configured")

// Mailer sends one plain-text system mail.
type Mailer interface {
	SendSystemEmail(ctx context.Context, fromEmail, toEmail, subject, textBody string) error
}

// Sender signs and mails setup links.
type Sender struct {
	Secret  string
	BaseURL string
	From    string
	Mail    Mailer
}

// Configured reports whether a link can be signed.
func (s Sender) Configured() bool { return s.Secret != "" }

// Send mails the link for mailbox to notifyEmail.
func (s Sender) Send(ctx context.Context, mailbox, notifyEmail string, kind Kind) error {
	if !s.Configured() {
		return ErrNotConfigured
	}
	link := fmt.Sprintf("%s/setup?token=%s", s.BaseURL, token.GenerateSetupToken(s.Secret, mailbox, TTL))
	subject, body := message(mailbox, link, kind)
	return s.Mail.SendSystemEmail(ctx, s.From, notifyEmail, subject, body)
}

func message(mailbox, link string, kind Kind) (subject, body string) {
	const ignore = "If you weren't expecting this, you can ignore this message."
	switch kind {
	case Reactivated:
		return "Your Codevertex mailbox is active again", fmt.Sprintf(
			"The mailbox %s has been reactivated. Mail received while it was suspended is still there.\n\n"+
				"Choose a new password here (link expires in 72 hours):\n%s\n\n%s", mailbox, link, ignore)
	case Reset:
		return "Choose a new password for " + mailbox, fmt.Sprintf(
			"An administrator of your organisation reset the password for the mailbox %s. "+
				"The old password no longer works.\n\n"+
				"Choose a new password here (link expires in 72 hours):\n%s\n\n%s", mailbox, link, ignore)
	default:
		return "Your Codevertex mailbox is ready", fmt.Sprintf(
			"Your new mailbox %s has been created.\n\n"+
				"Choose your password here (link expires in 72 hours):\n%s\n\n%s", mailbox, link, ignore)
	}
}
