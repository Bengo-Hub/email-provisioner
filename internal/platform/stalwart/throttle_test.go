package stalwart

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// fakeThrottleJMAP answers the throttle and action methods and records each request's arguments.
func fakeThrottleJMAP(t *testing.T, responses map[string]any) (*httptest.Server, map[string]map[string]any) {
	t.Helper()
	got := map[string]map[string]any{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			MethodCalls [][]json.RawMessage `json:"methodCalls"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		var method string
		_ = json.Unmarshal(req.MethodCalls[0][0], &method)
		var args map[string]any
		_ = json.Unmarshal(req.MethodCalls[0][1], &args)
		got[method] = args
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"methodResponses": [][]any{{method, responses[method], "c1"}}})
	}))
	t.Cleanup(srv.Close)
	return srv, got
}

func TestInboundThrottlesParsesV1Shape(t *testing.T) {
	// The exact shape production returned on 2026-12-01 for a stock rule, plus a conditional one.
	srv, _ := fakeThrottleJMAP(t, map[string]any{"x:MtaInboundThrottle/get": map[string]any{"list": []any{
		map[string]any{"enable": true, "description": "Sender IP throttle", "key": map[string]any{"remoteIp": true},
			"match": map[string]any{"match": map[string]any{}, "else": "true"}, "rate": map[string]any{"count": 5, "period": 1000}, "id": "i3c9reewabab"},
		map[string]any{"enable": true, "description": "cond", "key": map[string]any{},
			"match": map[string]any{"match": map[string]any{"0": map[string]any{"if": "x", "then": "true"}}, "else": "false"}, "rate": map[string]any{"count": 1, "period": 60000}, "id": "b"},
	}}})
	list, err := New(srv.URL, "a", "p").InboundThrottles(context.Background())
	if err != nil || len(list) != 2 {
		t.Fatalf("list %v err %v", list, err)
	}
	want := InboundThrottle{ID: "i3c9reewabab", Description: "Sender IP throttle", Enable: true, Keys: []string{"remoteIp"}, Match: "true", Count: 5, Period: time.Second}
	if !list[0].Equal(want) || list[0].ID != want.ID {
		t.Fatalf("got %+v", list[0])
	}
	if !strings.HasPrefix(list[1].Match, "\x00conditional:") {
		t.Fatalf("a conditional rule must never equal a desired rule: %q", list[1].Match)
	}
}

func TestApplyInboundThrottlesPayloadAndRejections(t *testing.T) {
	srv, got := fakeThrottleJMAP(t, map[string]any{"x:MtaInboundThrottle/set": map[string]any{
		"created":      map[string]any{"t0": map[string]any{"id": "n1"}},
		"updated":      map[string]any{"u1": nil},
		"destroyed":    []any{},
		"notDestroyed": map[string]any{"d1": map[string]any{"type": "notFound"}},
	}})
	rule := InboundThrottle{Description: "VexMail limit | x | per hour", Enable: true, Keys: []string{"authenticatedAs"},
		Match: "is_intersect(['a@b.co'], authenticated_as)", Count: 30, Period: time.Hour}
	upd := rule
	upd.ID = "u1"
	applied, err := New(srv.URL, "a", "p").ApplyInboundThrottles(context.Background(), ThrottleChanges{
		Create: []InboundThrottle{rule}, Update: []InboundThrottle{upd}, Destroy: []string{"d1"},
	})
	if applied != 2 || err == nil || !strings.Contains(err.Error(), "notDestroyed d1") {
		t.Fatalf("applied %d err %v", applied, err)
	}
	args := got["x:MtaInboundThrottle/set"]
	create, _ := args["create"].(map[string]any)
	t0, _ := create["t0"].(map[string]any)
	rate, _ := t0["rate"].(map[string]any)
	match, _ := t0["match"].(map[string]any)
	key, _ := t0["key"].(map[string]any)
	if rate["count"] != float64(30) || rate["period"] != float64(3600000) || match["else"] != rule.Match || key["authenticatedAs"] != true {
		t.Fatalf("create payload %v", t0)
	}
	if conds, _ := match["match"].(map[string]any); conds == nil || len(conds) != 0 {
		t.Fatalf("conditional list must be an empty object, got %v", match["match"])
	}
	if update, _ := args["update"].(map[string]any); update["u1"] == nil {
		t.Fatalf("update payload %v", args)
	}
}

func TestApplyInboundThrottlesEmptyMakesNoCall(t *testing.T) {
	applied, err := New("http://127.0.0.1:1", "a", "p").ApplyInboundThrottles(context.Background(), ThrottleChanges{})
	if applied != 0 || err != nil {
		t.Fatalf("applied %d err %v", applied, err)
	}
}

func TestReloadSettingsReturnsWarnings(t *testing.T) {
	srv, got := fakeThrottleJMAP(t, map[string]any{"x:Action/set": map[string]any{
		"created": map[string]any{"r1": map[string]any{"id": "x", "warnings": map[string]any{"DnsResolver: note": true}}},
	}})
	w, err := New(srv.URL, "a", "p").ReloadSettings(context.Background())
	if err != nil || len(w) != 1 || w[0] != "DnsResolver: note" {
		t.Fatalf("warnings %v err %v", w, err)
	}
	create, _ := got["x:Action/set"]["create"].(map[string]any)
	if r1, _ := create["r1"].(map[string]any); r1["@type"] != "ReloadSettings" {
		t.Fatalf("action payload %v", got["x:Action/set"])
	}
}
