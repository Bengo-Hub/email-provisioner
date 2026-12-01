package app

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/bengobox/email-provisioner/internal/modules/adminaudit"
	"github.com/bengobox/email-provisioner/internal/modules/setuplink"
)

type fakeAuditStore struct {
	created []adminaudit.Entry
	lastQ   adminaudit.ListQuery
	list    []adminaudit.Entry
}

func (f *fakeAuditStore) Create(_ context.Context, e adminaudit.Entry) (string, error) {
	f.created = append(f.created, e)
	return "id-1", nil
}

func (f *fakeAuditStore) List(_ context.Context, q adminaudit.ListQuery) ([]adminaudit.Entry, error) {
	f.lastQ = q
	return f.list, nil
}

type fakeMailboxes struct {
	exists      map[string]bool
	suspended   []string
	reactivated []string
}

func (f *fakeMailboxes) MailboxExists(_ context.Context, email string) (bool, error) {
	return f.exists[email], nil
}
func (f *fakeMailboxes) SuspendMailbox(_ context.Context, email string) error {
	f.suspended = append(f.suspended, email)
	return nil
}
func (f *fakeMailboxes) ReactivateMailbox(_ context.Context, email string) (string, error) {
	f.reactivated = append(f.reactivated, email)
	return "secret", nil
}

type fakeLinks struct {
	configured bool
	err        error
	sent       []string
	kinds      []setuplink.Kind
}

func (f *fakeLinks) Configured() bool { return f.configured }
func (f *fakeLinks) Send(_ context.Context, mailbox, notify string, kind setuplink.Kind) error {
	if f.err != nil {
		return f.err
	}
	f.sent = append(f.sent, mailbox+">"+notify)
	f.kinds = append(f.kinds, kind)
	return nil
}

type adminFixture struct {
	router http.Handler
	store  *fakeAuditStore
	mb     *fakeMailboxes
	links  *fakeLinks
}

func newAdminFixture(ready bool) *adminFixture {
	f := &adminFixture{
		store: &fakeAuditStore{},
		mb:    &fakeMailboxes{exists: map[string]bool{"jane@acme.example": true}},
		links: &fakeLinks{configured: true},
	}
	holder := &adminaudit.Holder{}
	if ready {
		holder.Set(f.store)
	}
	r := chi.NewRouter()
	r.Route("/internal", func(ir chi.Router) {
		mountAdmin(ir, adminDeps{log: zap.NewNop(), audit: holder, mailboxes: f.mb, links: f.links})
	})
	f.router = r
	return f
}

func (f *adminFixture) do(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	f.router.ServeHTTP(rec, req)
	return rec
}

func TestAuditRoutesAnswer503UntilTheStoreIsReady(t *testing.T) {
	f := newAdminFixture(false)
	if rec := f.do("POST", "/internal/admin-audit", `{"actor":"a@b.c","action":"x","result":"ok"}`); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("write: got %d", rec.Code)
	}
	if rec := f.do("GET", "/internal/admin-audit?scope=all", ""); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("list: got %d", rec.Code)
	}
}

func TestAuditWriteValidates(t *testing.T) {
	f := newAdminFixture(true)
	cases := map[string]string{
		"missing actor": `{"action":"mailbox.suspend","result":"ok"}`,
		"bad result":    `{"actor":"a@b.c","action":"mailbox.suspend","result":"maybe"}`,
		"long action":   `{"actor":"a@b.c","action":"` + strings.Repeat("x", 65) + `","result":"ok"}`,
		"huge metadata": `{"actor":"a@b.c","action":"x","result":"ok","metadata":{"d":"` + strings.Repeat("x", 5000) + `"}}`,
		"not json":      `nope`,
	}
	for name, body := range cases {
		if rec := f.do("POST", "/internal/admin-audit", body); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: got %d", name, rec.Code)
		}
	}
	rec := f.do("POST", "/internal/admin-audit",
		`{"actor":" Owner@Acme.Example ","tenant_id":"t1","action":"mailbox.suspend","target":"jane@acme.example","result":"ok","metadata":{"via":"sso"}}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("valid write: got %d %s", rec.Code, rec.Body)
	}
	if got := f.store.created[0]; got.Actor != "owner@acme.example" || got.TenantID != "t1" || got.Metadata["via"] != "sso" {
		t.Fatalf("stored %+v", got)
	}
}

func TestAuditListNeedsExactlyOneScope(t *testing.T) {
	f := newAdminFixture(true)
	for _, q := range []string{"", "?tenant_id=t1&scope=all", "?scope=everything"} {
		if rec := f.do("GET", "/internal/admin-audit"+q, ""); rec.Code != http.StatusBadRequest {
			t.Errorf("%q: got %d", q, rec.Code)
		}
	}
	if rec := f.do("GET", "/internal/admin-audit?tenant_id=t1&limit=500", ""); rec.Code != http.StatusOK {
		t.Fatalf("tenant list: got %d", rec.Code)
	}
	if f.store.lastQ.TenantID != "t1" || f.store.lastQ.AllTenants || f.store.lastQ.Limit != auditMaxPage {
		t.Fatalf("query %+v", f.store.lastQ)
	}
	now := time.Now().UTC()
	f.store.list = []adminaudit.Entry{{ID: "1", CreatedAt: now}}
	rec := f.do("GET", "/internal/admin-audit?scope=all&limit=1", "")
	var body struct {
		Entries    []adminaudit.Entry `json:"entries"`
		NextBefore string             `json:"next_before"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || len(body.Entries) != 1 || body.NextBefore == "" {
		t.Fatalf("page: %v %+v", err, body)
	}
	if !f.store.lastQ.AllTenants {
		t.Fatal("scope=all not passed through")
	}
}

func TestSuspendAndReactivate(t *testing.T) {
	f := newAdminFixture(true)
	if rec := f.do("POST", "/internal/mailboxes/nobody@acme.example/suspend", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown mailbox: got %d", rec.Code)
	}
	if rec := f.do("POST", "/internal/mailboxes/Jane@Acme.Example/suspend", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("suspend: got %d", rec.Code)
	}
	if len(f.mb.suspended) != 1 || f.mb.suspended[0] != "jane@acme.example" {
		t.Fatalf("suspended %v", f.mb.suspended)
	}
	rec := f.do("POST", "/internal/mailboxes/jane@acme.example/reactivate", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"link_sent":false`) {
		t.Fatalf("reactivate without link: %d %s", rec.Code, rec.Body)
	}
	rec = f.do("POST", "/internal/mailboxes/jane@acme.example/reactivate", `{"notify_email":"jane@home.example"}`)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"link_sent":true`) {
		t.Fatalf("reactivate with link: %d %s", rec.Code, rec.Body)
	}
	if f.links.kinds[0] != setuplink.Reactivated {
		t.Fatal("wrong mail kind")
	}
}

func TestResetPassword(t *testing.T) {
	f := newAdminFixture(true)
	if rec := f.do("POST", "/internal/mailboxes/jane@acme.example/reset-password", `{}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("no notify: got %d", rec.Code)
	}
	if rec := f.do("POST", "/internal/mailboxes/jane@acme.example/reset-password", `{"notify_email":"jane@acme.example"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("link to the mailbox itself: got %d", rec.Code)
	}
	if len(f.mb.reactivated) != 0 {
		t.Fatal("password changed on a refused request")
	}

	f.links.configured = false
	if rec := f.do("POST", "/internal/mailboxes/jane@acme.example/reset-password", `{"notify_email":"jane@home.example"}`); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("no token secret: got %d", rec.Code)
	}
	if len(f.mb.reactivated) != 0 {
		t.Fatal("password changed although no link could be signed")
	}

	f.links.configured = true
	rec := f.do("POST", "/internal/mailboxes/jane@acme.example/reset-password", `{"notify_email":"jane@home.example"}`)
	if rec.Code != http.StatusOK || f.links.kinds[0] != setuplink.Reset || f.links.sent[0] != "jane@acme.example>jane@home.example" {
		t.Fatalf("reset: %d %s %v", rec.Code, rec.Body, f.links.sent)
	}

	f.links.err = errors.New("smtp down")
	if rec := f.do("POST", "/internal/mailboxes/jane@acme.example/reset-password", `{"notify_email":"jane@home.example"}`); rec.Code != http.StatusBadGateway {
		t.Fatalf("mail failure: got %d", rec.Code)
	}
}
