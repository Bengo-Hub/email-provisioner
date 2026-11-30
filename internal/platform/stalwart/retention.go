package stalwart

import (
	"context"
	"fmt"
	"time"
)

// MailAccount is one Stalwart account that can hold mail. ID is both the
// x:Account id and the JMAP accountId the admin uses for delegated mail calls
// (the support reader relies on the same equivalence).
type MailAccount struct {
	ID    string
	Email string
}

// ListMailAccounts returns every account that has an email address.
func (c *Client) ListMailAccounts(ctx context.Context) ([]MailAccount, error) {
	res, err := c.call(ctx, "x:Account/query", map[string]any{})
	if err != nil {
		return nil, fmt.Errorf("query accounts: %w", err)
	}
	ids, _ := res["ids"].([]any)
	if len(ids) == 0 {
		return nil, nil
	}
	getRes, err := c.call(ctx, "x:Account/get", map[string]any{"ids": ids, "properties": []string{"emailAddress"}})
	if err != nil {
		return nil, fmt.Errorf("get accounts: %w", err)
	}
	list, _ := getRes["list"].([]any)
	out := make([]MailAccount, 0, len(list))
	for _, item := range list {
		m, _ := item.(map[string]any)
		id, _ := m["id"].(string)
		email, _ := m["emailAddress"].(string)
		if id != "" && email != "" {
			out = append(out, MailAccount{ID: id, Email: email})
		}
	}
	return out, nil
}

// MailboxIDByRole returns the id of the account's mailbox with the given role
// ("drafts", "trash", "junk", ...), or "" when the account has none.
func (c *Client) MailboxIDByRole(ctx context.Context, accountID, role string) (string, error) {
	res, err := c.call(ctx, "Mailbox/get", map[string]any{"accountId": accountID, "ids": nil, "properties": []string{"id", "role"}})
	if err != nil {
		return "", fmt.Errorf("list mailboxes: %w", err)
	}
	list, _ := res["list"].([]any)
	for _, item := range list {
		m, _ := item.(map[string]any)
		if r, _ := m["role"].(string); r == role {
			id, _ := m["id"].(string)
			return id, nil
		}
	}
	return "", nil
}

// QueryOlderThan returns up to limit ids of messages in mailboxID whose
// receivedAt is before the cutoff, oldest first. For a draft, receivedAt is
// the time it was last saved, so this finds drafts idle since the cutoff.
func (c *Client) QueryOlderThan(ctx context.Context, accountID, mailboxID string, cutoff time.Time, limit int) ([]string, error) {
	res, err := c.call(ctx, "Email/query", map[string]any{
		"accountId": accountID,
		"filter":    map[string]any{"inMailbox": mailboxID, "before": cutoff.UTC().Format(time.RFC3339)},
		"sort":      []map[string]any{{"property": "receivedAt", "isAscending": true}},
		"limit":     limit,
	})
	if err != nil {
		return nil, fmt.Errorf("query old messages: %w", err)
	}
	raw, _ := res["ids"].([]any)
	ids := make([]string, 0, len(raw))
	for _, v := range raw {
		if s, ok := v.(string); ok {
			ids = append(ids, s)
		}
	}
	return ids, nil
}

// DestroyEmails permanently deletes messages and fails if any is refused.
func (c *Client) DestroyEmails(ctx context.Context, accountID string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	res, err := c.call(ctx, "Email/set", map[string]any{"accountId": accountID, "destroy": ids})
	if err != nil {
		return fmt.Errorf("destroy emails: %w", err)
	}
	if notDestroyed, _ := res["notDestroyed"].(map[string]any); len(notDestroyed) > 0 {
		return fmt.Errorf("destroy refused for %d messages: %v", len(notDestroyed), notDestroyed)
	}
	return nil
}
