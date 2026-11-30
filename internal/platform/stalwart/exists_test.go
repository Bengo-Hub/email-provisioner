package stalwart

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// fakeAccountJMAP answers the three admin methods MailboxExists uses, decoding the
// real request shape (methodCalls[0] = [name, args, id]) the way Stalwart does.
func fakeAccountJMAP(t *testing.T, domains map[string]string, accounts map[string]string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			MethodCalls [][3]json.RawMessage `json:"methodCalls"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.MethodCalls) != 1 {
			t.Fatalf("bad jmap request: %v", err)
		}
		var name string
		var args map[string]any
		_ = json.Unmarshal(req.MethodCalls[0][0], &name)
		_ = json.Unmarshal(req.MethodCalls[0][1], &args)

		var out map[string]any
		switch name {
		case "x:Domain/query":
			filter, _ := args["filter"].(map[string]any)
			ids := []string{}
			if id, ok := domains[filter["name"].(string)]; ok {
				ids = append(ids, id)
			}
			out = map[string]any{"ids": ids}
		case "x:Account/query":
			ids := []string{}
			for id := range accounts {
				ids = append(ids, id)
			}
			out = map[string]any{"ids": ids}
		case "x:Account/get":
			list := []any{}
			for id, addr := range accounts {
				list = append(list, map[string]any{"id": id, "emailAddress": addr})
			}
			out = map[string]any{"list": list}
		default:
			t.Fatalf("unexpected method %s", name)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"methodResponses": []any{[]any{name, out, "c1"}},
		})
	}))
}

func TestMailboxExists(t *testing.T) {
	srv := fakeAccountJMAP(t,
		map[string]string{"codevertexafrica.com": "d1"},
		map[string]string{"a1": "info@codevertexafrica.com"},
	)
	defer srv.Close()
	c := New(srv.URL, "admin", "x")
	ctx := context.Background()

	cases := []struct {
		email string
		want  bool
	}{
		{"info@codevertexafrica.com", true},
		{"INFO@CodevertexAfrica.com", true},
		{"newperson@codevertexafrica.com", false},
		{"someone@not-hosted.example", false},
	}
	for _, c2 := range cases {
		got, err := c.MailboxExists(ctx, c2.email)
		if err != nil {
			t.Fatalf("MailboxExists(%q) error: %v", c2.email, err)
		}
		if got != c2.want {
			t.Errorf("MailboxExists(%q) = %v, want %v", c2.email, got, c2.want)
		}
	}

	if _, err := c.MailboxExists(ctx, "not-an-address"); err == nil {
		t.Error("expected an error for an address without @")
	}
}
