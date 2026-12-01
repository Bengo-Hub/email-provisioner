package stalwart

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"
)

// InboundThrottle is one x:MtaInboundThrottle rule (Stalwart v1.2). Stalwart checks these rules
// during an SMTP session, and JMAP EmailSubmission runs the same session internally, so a rule
// keyed on authenticatedAs limits what one mailbox submits whichever way it sends. Over the limit
// the sender gets "452 4.4.5 Rate limit exceeded" (a temporary failure). Proven on a copy of
// production, rehearsal 3 (2026-12-01).
//
// Rules are read at load time: after a change, ReloadSettings must run before they apply. The
// server validates Match on set (a bad expression is rejected, never stored).
type InboundThrottle struct {
	ID          string
	Description string
	Enable      bool
	// Keys are MtaInboundThrottleKey names, e.g. "authenticatedAs".
	Keys []string
	// Match is the boolean expression, stored as the x:Expression default ("else").
	Match  string
	Count  int
	Period time.Duration
}

// Equal reports whether two rules have the same settings (ids are ignored).
func (t InboundThrottle) Equal(o InboundThrottle) bool {
	if t.Description != o.Description || t.Enable != o.Enable || t.Match != o.Match ||
		t.Count != o.Count || t.Period != o.Period || len(t.Keys) != len(o.Keys) {
		return false
	}
	a, b := sortedCopy(t.Keys), sortedCopy(o.Keys)
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

func (t InboundThrottle) props() map[string]any {
	keys := make(map[string]any, len(t.Keys))
	for _, k := range t.Keys {
		keys[k] = true
	}
	return map[string]any{
		"description": t.Description,
		"enable":      t.Enable,
		"key":         keys,
		"match":       map[string]any{"match": map[string]any{}, "else": t.Match},
		"rate":        map[string]any{"count": t.Count, "period": t.Period.Milliseconds()},
	}
}

func throttleFromJMAP(m map[string]any) InboundThrottle {
	t := InboundThrottle{}
	t.ID, _ = m["id"].(string)
	t.Description, _ = m["description"].(string)
	t.Enable, _ = m["enable"].(bool)
	if keys, ok := m["key"].(map[string]any); ok {
		for k, v := range keys {
			if on, _ := v.(bool); on {
				t.Keys = append(t.Keys, k)
			}
		}
		sort.Strings(t.Keys)
	}
	if match, ok := m["match"].(map[string]any); ok {
		t.Match, _ = match["else"].(string)
		// A rule using the conditional list form is not one this service wrote; mark it so it
		// never compares equal to a desired rule.
		if conds, _ := match["match"].(map[string]any); len(conds) > 0 {
			t.Match = "\x00conditional:" + t.Match
		}
	}
	if rate, ok := m["rate"].(map[string]any); ok {
		c, _ := rate["count"].(float64)
		p, _ := rate["period"].(float64)
		t.Count = int(c)
		t.Period = time.Duration(p) * time.Millisecond
	}
	return t
}

// InboundThrottles lists every x:MtaInboundThrottle rule.
func (c *Client) InboundThrottles(ctx context.Context) ([]InboundThrottle, error) {
	res, err := c.call(ctx, "x:MtaInboundThrottle/get", map[string]any{"ids": nil})
	if err != nil {
		return nil, fmt.Errorf("list inbound throttles: %w", err)
	}
	list, _ := res["list"].([]any)
	out := make([]InboundThrottle, 0, len(list))
	for _, item := range list {
		if m, ok := item.(map[string]any); ok {
			out = append(out, throttleFromJMAP(m))
		}
	}
	return out, nil
}

// ThrottleChanges is one batch of rule writes.
type ThrottleChanges struct {
	Create  []InboundThrottle
	Update  []InboundThrottle // ID set
	Destroy []string
}

// Empty reports a batch with nothing to write.
func (c ThrottleChanges) Empty() bool {
	return len(c.Create) == 0 && len(c.Update) == 0 && len(c.Destroy) == 0
}

// ApplyInboundThrottles writes one batch in a single x:MtaInboundThrottle/set and returns how many
// writes the server accepted. Rejected writes are returned together as an error; the accepted ones
// still count, so the caller reloads settings when applied > 0 even if err != nil.
func (c *Client) ApplyInboundThrottles(ctx context.Context, ch ThrottleChanges) (applied int, err error) {
	if ch.Empty() {
		return 0, nil
	}
	args := map[string]any{}
	if len(ch.Create) > 0 {
		create := make(map[string]any, len(ch.Create))
		for i, t := range ch.Create {
			create[fmt.Sprintf("t%d", i)] = t.props()
		}
		args["create"] = create
	}
	if len(ch.Update) > 0 {
		update := make(map[string]any, len(ch.Update))
		for _, t := range ch.Update {
			update[t.ID] = t.props()
		}
		args["update"] = update
	}
	if len(ch.Destroy) > 0 {
		args["destroy"] = ch.Destroy
	}
	res, err := c.call(ctx, "x:MtaInboundThrottle/set", args)
	if err != nil {
		return 0, fmt.Errorf("save inbound throttles: %w", err)
	}
	created, _ := res["created"].(map[string]any)
	updated, _ := res["updated"].(map[string]any)
	destroyed, _ := res["destroyed"].([]any)
	applied = len(created) + len(updated) + len(destroyed)

	var rejected []string
	for _, k := range []string{"notCreated", "notUpdated", "notDestroyed"} {
		if m, _ := res[k].(map[string]any); len(m) > 0 {
			ids := make([]string, 0, len(m))
			for id := range m {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			for _, id := range ids {
				rejected = append(rejected, fmt.Sprintf("%s %s: %v", k, id, m[id]))
			}
		}
	}
	if len(rejected) > 0 {
		return applied, fmt.Errorf("inbound throttle writes rejected: %s", strings.Join(rejected, "; "))
	}
	return applied, nil
}

// ReloadSettings runs Stalwart's ReloadSettings action, which makes rule changes take effect without
// a restart, and returns the server's warnings (for example the DNSSEC note) for logging.
func (c *Client) ReloadSettings(ctx context.Context) (warnings []string, err error) {
	res, err := c.call(ctx, "x:Action/set", map[string]any{
		"create": map[string]any{"r1": map[string]any{"@type": "ReloadSettings"}},
	})
	if err != nil {
		return nil, fmt.Errorf("reload settings: %w", err)
	}
	if rejected, _ := res["notCreated"].(map[string]any); rejected["r1"] != nil {
		return nil, fmt.Errorf("reload settings rejected: %v", rejected["r1"])
	}
	created, _ := res["created"].(map[string]any)
	r1, _ := created["r1"].(map[string]any)
	if w, ok := r1["warnings"].(map[string]any); ok {
		for k := range w {
			warnings = append(warnings, k)
		}
		sort.Strings(warnings)
	}
	return warnings, nil
}
