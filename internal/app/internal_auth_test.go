package app

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/config"
	"github.com/bengobox/email-provisioner/internal/modules/adminaudit"
)

// newTestRouter mounts the internal routes with no Stalwart client behind them.
func newTestRouter(t *testing.T, key string) http.Handler {
	t.Helper()
	r := chi.NewRouter()
	mountInternal(r, &config.Config{InternalServiceKey: key}, zap.NewNop(), nil, adminDeps{log: zap.NewNop(), audit: &adminaudit.Holder{}})
	return r
}

func TestRequireServiceKey(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	cases := []struct {
		name       string
		configured string
		sent       string
		want       int
	}{
		{"matching key", "s3cret-test-key", "s3cret-test-key", http.StatusOK},
		{"wrong key", "s3cret-test-key", "other", http.StatusUnauthorized},
		{"missing header", "s3cret-test-key", "", http.StatusUnauthorized},
		{"unset key fails closed", "", "", http.StatusUnauthorized},
		{"unset key refuses any header", "", "anything", http.StatusUnauthorized},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := requireServiceKey(tc.configured, zap.NewNop())(ok)
			req := httptest.NewRequest(http.MethodGet, "/internal/mail-stats", nil)
			if tc.sent != "" {
				req.Header.Set("X-API-Key", tc.sent)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status %d, want %d", rec.Code, tc.want)
			}
		})
	}
}

func TestInternalRoutesAreGuarded(t *testing.T) {
	// The routes are mounted with a nil Stalwart client: a request that got past the guard would
	// panic, so a 401 proves the guard runs first on every route.
	r := newTestRouter(t, "")
	for _, rt := range []struct{ method, path string }{
		{http.MethodGet, "/internal/mail-stats"},
		{http.MethodPost, "/internal/domains"},
		{http.MethodPost, "/internal/accounts"},
		{http.MethodPut, "/internal/delivery-webhook"},
		{http.MethodGet, "/internal/domains/example.com/usage-summary"},
		{http.MethodDelete, "/internal/mailboxes/a@example.com"},
	} {
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(rt.method, rt.path, nil))
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s %s: status %d, want 401", rt.method, rt.path, rec.Code)
		}
	}
}

func TestCreateAccountValidation(t *testing.T) {
	r := newTestRouter(t, "k")
	for _, body := range []string{`{"email":"no-at-sign"}`, `{"email":"a@b.c","quota_mb":-1}`, `not json`} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/internal/accounts", strings.NewReader(body))
		req.Header.Set("X-API-Key", "k")
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("body %s: status %d, want 400", body, rec.Code)
		}
	}
}
