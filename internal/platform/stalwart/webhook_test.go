package stalwart

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDeliveryWebhookProps(t *testing.T) {
	p := deliveryWebhookProps("http://hook", "k")
	if p["eventsPolicy"] != "include" || p["lossy"] != false || p["enable"] != true {
		t.Fatalf("props %v", p)
	}
	events, _ := p["events"].(map[string]any)
	// Only permanent failures, under both the v0.16 and the v1.2 event names; never delivered events.
	if len(events) != 3 || events["delivery.failed"] != true || events["delivery.dsn-perm-fail"] != true ||
		events["delivery.rcpt-to-rejected"] != true {
		t.Fatalf("only permanent failures are subscribed, got %v", events)
	}
	key, _ := p["signatureKey"].(map[string]any)
	if key["@type"] != "Value" || key["secret"] != "k" {
		t.Fatalf("signature key %v", key)
	}
}

// fakeJMAP answers x:WebHook/get with the given list and records the x:WebHook/set arguments.
func fakeJMAP(t *testing.T, existing []map[string]any, setResult map[string]any) (*httptest.Server, *map[string]any) {
	t.Helper()
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			MethodCalls [][]json.RawMessage `json:"methodCalls"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		var method string
		_ = json.Unmarshal(req.MethodCalls[0][0], &method)
		var resp any
		switch method {
		case "x:WebHook/get":
			resp = map[string]any{"list": existing}
		case "x:WebHook/set":
			_ = json.Unmarshal(req.MethodCalls[0][1], &got)
			resp = setResult
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"methodResponses": [][]any{{method, resp, "c1"}}})
	}))
	t.Cleanup(srv.Close)
	return srv, &got
}

func TestUpsertDeliveryWebhookCreatesWhenMissing(t *testing.T) {
	srv, got := fakeJMAP(t, nil, map[string]any{"created": map[string]any{"w1": map[string]any{"id": "x"}}})
	c := New(srv.URL, "admin", "pw")
	if err := c.UpsertDeliveryWebhook(context.Background(), "http://hook", "key1"); err != nil {
		t.Fatal(err)
	}
	if _, ok := (*got)["create"]; !ok || (*got)["update"] != nil {
		t.Fatalf("expected a create, got %v", *got)
	}
}

func TestUpsertDeliveryWebhookUpdatesTheSameUrl(t *testing.T) {
	srv, got := fakeJMAP(t, []map[string]any{{"id": "other", "url": "http://elsewhere"}, {"id": "mine", "url": "http://hook"}},
		map[string]any{"updated": map[string]any{"mine": nil}})
	c := New(srv.URL, "admin", "pw")
	if err := c.UpsertDeliveryWebhook(context.Background(), "http://hook", "key2"); err != nil {
		t.Fatal(err)
	}
	upd, _ := (*got)["update"].(map[string]any)
	if _, ok := upd["mine"]; !ok || len(upd) != 1 || (*got)["create"] != nil {
		t.Fatalf("expected an update of the matching webhook only, got %v", *got)
	}
}

func TestUpsertDeliveryWebhookReportsRejection(t *testing.T) {
	srv, _ := fakeJMAP(t, nil, map[string]any{"notCreated": map[string]any{"w1": map[string]any{"type": "invalidProperties"}}})
	c := New(srv.URL, "admin", "pw")
	err := c.UpsertDeliveryWebhook(context.Background(), "http://hook", "key")
	if err == nil || !strings.Contains(err.Error(), "rejected") {
		t.Fatalf("a rejected create must be an error, got %v", err)
	}
	if err := c.UpsertDeliveryWebhook(context.Background(), "", "key"); err == nil {
		t.Fatal("an empty url must be refused")
	}
}
