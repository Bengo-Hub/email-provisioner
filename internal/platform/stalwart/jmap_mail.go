package stalwart

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// Standard JMAP mail reads (RFC 8621) used by the inbound support reader. The admin login reads any
// account by passing that account's x:Account id as accountId, the same delegation SendSystemEmail
// already relies on. Request shapes follow mail-ui's src/lib/jmap-mail.ts, which runs them live.

// Header properties requested on Email/get. Each comes back under its full property name.
const (
	HeaderAutoSubmitted = "header:Auto-Submitted:asText"
	HeaderXAutoreply    = "header:X-Autoreply:asText"
	HeaderXAutoResponse = "header:X-Autorespond:asText"
	HeaderPrecedence    = "header:Precedence:asText"
	HeaderContentType   = "header:Content-Type:asText"
	HeaderReturnPath    = "header:Return-Path:asText"
	HeaderDeliveredTo   = "header:Delivered-To:asText"
	HeaderXOriginalTo   = "header:X-Original-To:asText"
	// HeaderSpamStatus is the verdict header Stalwart's spam filter adds ("Yes, score=..." or "No, ...").
	HeaderSpamStatus = "header:X-Spam-Status:asText"
)

// EmailAddress is a JMAP EmailAddress.
type EmailAddress struct {
	Name  string `json:"name"`
	Email string `json:"email"`
}

// BodyPart is the subset of a JMAP EmailBodyPart the reader needs.
type BodyPart struct {
	PartID      string `json:"partId"`
	BlobID      string `json:"blobId"`
	Size        int64  `json:"size"`
	Name        string `json:"name"`
	Type        string `json:"type"`
	Disposition string `json:"disposition"`
	CID         string `json:"cid"`
}

// BodyValue is one entry of a JMAP Email's bodyValues map.
type BodyValue struct {
	Value string `json:"value"`
}

// InboundEmail is one message as returned by Email/get with InboundEmailProperties.
type InboundEmail struct {
	ID          string               `json:"id"`
	MessageID   []string             `json:"messageId"`
	InReplyTo   []string             `json:"inReplyTo"`
	References  []string             `json:"references"`
	From        []EmailAddress       `json:"from"`
	To          []EmailAddress       `json:"to"`
	Cc          []EmailAddress       `json:"cc"`
	Subject     string               `json:"subject"`
	ReceivedAt  string               `json:"receivedAt"`
	Keywords    map[string]bool      `json:"keywords"`
	TextBody    []BodyPart           `json:"textBody"`
	HTMLBody    []BodyPart           `json:"htmlBody"`
	BodyValues  map[string]BodyValue `json:"bodyValues"`
	Attachments []BodyPart           `json:"attachments"`

	AutoSubmitted string `json:"header:Auto-Submitted:asText"`
	XAutoreply    string `json:"header:X-Autoreply:asText"`
	XAutorespond  string `json:"header:X-Autorespond:asText"`
	Precedence    string `json:"header:Precedence:asText"`
	ContentType   string `json:"header:Content-Type:asText"`
	ReturnPath    string `json:"header:Return-Path:asText"`
	SpamStatus    string `json:"header:X-Spam-Status:asText"`
	DeliveredTo   string `json:"header:Delivered-To:asText"`
	XOriginalTo   string `json:"header:X-Original-To:asText"`
}

// Text joins the values of the message's text body parts.
func (e InboundEmail) Text() string { return e.joinParts(e.TextBody) }

// HTML joins the values of the message's HTML body parts.
func (e InboundEmail) HTML() string { return e.joinParts(e.HTMLBody) }

func (e InboundEmail) joinParts(parts []BodyPart) string {
	var b strings.Builder
	for _, p := range parts {
		if v, ok := e.BodyValues[p.PartID]; ok {
			if b.Len() > 0 {
				b.WriteString("\n")
			}
			b.WriteString(v.Value)
		}
	}
	return b.String()
}

// InboundEmailProperties is the Email/get property list the reader asks for.
var InboundEmailProperties = []string{
	"id", "messageId", "inReplyTo", "references", "from", "to", "cc", "subject", "receivedAt",
	"keywords", "textBody", "htmlBody", "bodyValues", "attachments",
	HeaderAutoSubmitted, HeaderXAutoreply, HeaderXAutoResponse, HeaderPrecedence, HeaderContentType,
	HeaderReturnPath, HeaderSpamStatus, HeaderDeliveredTo, HeaderXOriginalTo,
}

// AccountIDForEmail returns the x:Account id of an existing mailbox, or an error when none exists.
func (c *Client) AccountIDForEmail(ctx context.Context, email string) (string, error) {
	localPart, domainPart, ok := strings.Cut(email, "@")
	if !ok || domainPart == "" {
		return "", fmt.Errorf("invalid email %q", email)
	}
	domainID, err := c.resolveDomainID(ctx, domainPart)
	if err != nil {
		return "", err
	}
	id, err := c.findAccountIDByLocalPart(ctx, domainID, localPart, email)
	if err != nil {
		return "", err
	}
	if id == "" {
		return "", fmt.Errorf("account %s not found in Stalwart", email)
	}
	return id, nil
}

// InboxID returns the id of the account's mailbox with role "inbox".
func (c *Client) InboxID(ctx context.Context, accountID string) (string, error) {
	res, err := c.call(ctx, "Mailbox/get", map[string]any{"accountId": accountID, "ids": nil, "properties": []string{"id", "role"}})
	if err != nil {
		return "", fmt.Errorf("list mailboxes: %w", err)
	}
	list, _ := res["list"].([]any)
	for _, m := range list {
		mm, _ := m.(map[string]any)
		if role, _ := mm["role"].(string); role == "inbox" {
			id, _ := mm["id"].(string)
			return id, nil
		}
	}
	return "", fmt.Errorf("no inbox mailbox for account %s", accountID)
}

// QueryUnseen returns up to limit ids of messages in mailboxID that do not carry $seen, oldest first.
func (c *Client) QueryUnseen(ctx context.Context, accountID, mailboxID string, limit int) ([]string, error) {
	if limit <= 0 {
		limit = 25
	}
	res, err := c.call(ctx, "Email/query", map[string]any{
		"accountId": accountID,
		"filter":    map[string]any{"inMailbox": mailboxID, "notKeyword": "$seen"},
		"sort":      []map[string]any{{"property": "receivedAt", "isAscending": true}},
		"limit":     limit,
	})
	if err != nil {
		return nil, fmt.Errorf("query unseen: %w", err)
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

// GetEmails fetches full messages (bodies, attachments metadata and the filter headers).
func (c *Client) GetEmails(ctx context.Context, accountID string, ids []string) ([]InboundEmail, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	res, err := c.call(ctx, "Email/get", map[string]any{
		"accountId":           accountID,
		"ids":                 ids,
		"properties":          InboundEmailProperties,
		"fetchTextBodyValues": true,
		"fetchHTMLBodyValues": true,
	})
	if err != nil {
		return nil, fmt.Errorf("get emails: %w", err)
	}
	var out struct {
		List []InboundEmail `json:"list"`
	}
	if err := remarshal(res, &out); err != nil {
		return nil, fmt.Errorf("decode emails: %w", err)
	}
	return out.List, nil
}

// MarkSeen adds the $seen keyword to every message in ids.
func (c *Client) MarkSeen(ctx context.Context, accountID string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	update := make(map[string]any, len(ids))
	for _, id := range ids {
		update[id] = map[string]any{"keywords/$seen": true}
	}
	res, err := c.call(ctx, "Email/set", map[string]any{"accountId": accountID, "update": update})
	if err != nil {
		return fmt.Errorf("mark seen: %w", err)
	}
	if notUpdated, _ := res["notUpdated"].(map[string]any); len(notUpdated) > 0 {
		return fmt.Errorf("mark seen rejected for %d messages: %v", len(notUpdated), notUpdated)
	}
	return nil
}

// DownloadBlob reads one blob through the session's downloadUrl. It refuses a blob larger than
// maxBytes instead of truncating it.
func (c *Client) DownloadBlob(ctx context.Context, accountID, blobID, name, contentType string, maxBytes int64) ([]byte, error) {
	tmpl, err := c.downloadTemplate(ctx)
	if err != nil {
		return nil, err
	}
	if name == "" {
		name = "attachment"
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	path := strings.NewReplacer(
		"{accountId}", url.PathEscape(accountID),
		"{blobId}", url.PathEscape(blobID),
		"{name}", url.PathEscape(name),
		"{type}", url.QueryEscape(contentType),
	).Replace(tmpl)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return nil, fmt.Errorf("build download request: %w", err)
	}
	req.SetBasicAuth(c.adminUser, c.adminPass)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("download blob: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("download blob returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read blob: %w", err)
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("blob larger than %d bytes", maxBytes)
	}
	return data, nil
}

// fallbackDownloadPath is the template Stalwart's session returned when checked live on 2026-08-19.
const fallbackDownloadPath = "/jmap/download/{accountId}/{blobId}/{name}?accept={type}"

// downloadTemplate reads downloadUrl from /jmap/session once and keeps only its path and query.
// The session advertises the public hostname, while this client must stay on the cluster address
// in baseURL.
func (c *Client) downloadTemplate(ctx context.Context) (string, error) {
	c.mu.Lock()
	if c.downloadPath != "" {
		p := c.downloadPath
		c.mu.Unlock()
		return p, nil
	}
	c.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/jmap/session", nil)
	if err != nil {
		return "", fmt.Errorf("build session request: %w", err)
	}
	req.SetBasicAuth(c.adminUser, c.adminPass)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("fetch jmap session: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("jmap session returned HTTP %d", resp.StatusCode)
	}
	var session struct {
		DownloadURL string `json:"downloadUrl"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&session); err != nil {
		return "", fmt.Errorf("decode jmap session: %w", err)
	}
	p := downloadPathFrom(session.DownloadURL)

	c.mu.Lock()
	c.downloadPath = p
	c.mu.Unlock()
	return p, nil
}

// downloadPathFrom strips the scheme and host from a session downloadUrl template, falling back
// to the known Stalwart layout when the template is empty or unusable.
func downloadPathFrom(raw string) string {
	if raw == "" || !strings.Contains(raw, "{blobId}") {
		return fallbackDownloadPath
	}
	if i := strings.Index(raw, "://"); i >= 0 {
		rest := raw[i+3:]
		slash := strings.Index(rest, "/")
		if slash < 0 {
			return fallbackDownloadPath
		}
		return rest[slash:]
	}
	if strings.HasPrefix(raw, "/") {
		return raw
	}
	return fallbackDownloadPath
}

// remarshal converts a decoded JMAP response map into a typed struct.
func remarshal(in any, out any) error {
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, out)
}
