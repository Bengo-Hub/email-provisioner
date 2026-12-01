package sendlimits

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	httpware "github.com/Bengo-Hub/httpware"
)

// sendingLimitsPath is subscriptions-api's S2S list (INTERNAL_SERVICE_KEY).
const sendingLimitsPath = "/api/v1/s2s/email/licenses/sending-limits"

// sourceTimeout bounds one call; the list is a single indexed query.
const sourceTimeout = 15 * time.Second

// maxListBytes caps the response read (about 50,000 mailboxes).
const maxListBytes = 8 << 20

// ErrSourceUnavailable marks a failure worth retrying later (network, 429, 5xx).
var ErrSourceUnavailable = errors.New("subscriptions-api unavailable")

// HTTPSource reads the mailbox list from subscriptions-api.
type HTTPSource struct {
	BaseURL string
	Key     string
	Client  *http.Client
}

// NewHTTPSource builds the source with its own bounded HTTP client.
func NewHTTPSource(baseURL, key string) *HTTPSource {
	return &HTTPSource{BaseURL: strings.TrimRight(baseURL, "/"), Key: key, Client: &http.Client{Timeout: sourceTimeout}}
}

// Mailboxes returns every licensed mailbox with its plan's limits. Any error means "no answer":
// the caller keeps the rules it has.
func (s *HTTPSource) Mailboxes(ctx context.Context) ([]Mailbox, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.BaseURL+sendingLimitsPath, nil)
	if err != nil {
		return nil, fmt.Errorf("build sending limits request: %w", err)
	}
	req.Header.Set(httpware.HeaderAPIKey, s.Key)
	req.Header.Set("Accept", "application/json")
	resp, err := s.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSourceUnavailable, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("%w: HTTP %d", ErrSourceUnavailable, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("sending limits list: HTTP %d", resp.StatusCode)
	}
	var body struct {
		Mailboxes *[]Mailbox `json:"mailboxes"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxListBytes)).Decode(&body); err != nil {
		return nil, fmt.Errorf("decode sending limits list: %w", err)
	}
	if body.Mailboxes == nil {
		// A body without the field is not an empty list; refusing it keeps a bad deploy on either
		// side from wiping every tier.
		return nil, errors.New("sending limits list: response has no mailboxes field")
	}
	return *body.Mailboxes, nil
}
