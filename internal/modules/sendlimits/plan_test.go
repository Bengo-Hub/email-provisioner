package sendlimits

import (
	"strings"
	"testing"
	"time"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

var lite = Limits{PerMinute: 10, PerHour: 30, PerDay: 200, RecipientsPerDay: 500}
var standard = Limits{PerMinute: 15, PerHour: 60, PerDay: 500, RecipientsPerDay: 1500}

func ruleByDesc(t *testing.T, rules []stalwart.InboundThrottle, desc string) stalwart.InboundThrottle {
	t.Helper()
	for _, r := range rules {
		if r.Description == desc {
			return r
		}
	}
	t.Fatalf("no rule %q in %v", desc, descs(rules))
	return stalwart.InboundThrottle{}
}

func descs(rules []stalwart.InboundThrottle) []string {
	out := make([]string, len(rules))
	for i, r := range rules {
		out[i] = r.Description
	}
	return out
}

func TestBuildPlanOneRuleSetPerTier(t *testing.T) {
	p := BuildPlan([]Mailbox{
		{Email: " Jane@Acme.co.ke ", PlanCode: "EMAIL_LITE", Limits: lite},
		{Email: "bob@acme.co.ke", PlanCode: "EMAIL_LITE", Limits: lite},
		{Email: "cto@acme.co.ke", PlanCode: "EMAIL_STANDARD", Limits: standard},
	}, Policy{Default: Limits{PerHour: 100, PerDay: 300}, Exempt: []string{"no-reply@codevertexafrica.com"}})

	if p.Tiered != 3 || len(p.Skipped) != 0 {
		t.Fatalf("tiered %d skipped %v", p.Tiered, p.Skipped)
	}
	// 4 windows per tier for 2 tiers, plus 2 floor windows.
	if len(p.Rules) != 10 {
		t.Fatalf("rules %v", descs(p.Rules))
	}
	liteName := DescriptionPrefix + "EMAIL_LITE (10/min, 30/h, 200/day, 500 recipients/day) | "
	hourRule := ruleByDesc(t, p.Rules, liteName+"messages per hour")
	if hourRule.Count != 30 || hourRule.Period != time.Hour || !hourRule.Enable ||
		len(hourRule.Keys) != 1 || hourRule.Keys[0] != "authenticatedAs" ||
		hourRule.Match != "is_intersect(['bob@acme.co.ke', 'jane@acme.co.ke'], authenticated_as)" {
		t.Fatalf("lite hour rule %+v", hourRule)
	}
	if r := ruleByDesc(t, p.Rules, liteName+"messages per minute"); r.Count != 10 || r.Period != time.Minute {
		t.Fatalf("minute rule %+v", r)
	}
	if r := ruleByDesc(t, p.Rules, liteName+"messages per day"); r.Count != 200 || r.Period != 24*time.Hour {
		t.Fatalf("day rule %+v", r)
	}
	rcpt := ruleByDesc(t, p.Rules, liteName+"recipients per day")
	if rcpt.Count != 500 || rcpt.Period != 24*time.Hour+time.Second || !strings.HasPrefix(rcpt.Match, "!is_empty(rcpt) && is_intersect(") {
		t.Fatalf("recipient rule %+v", rcpt)
	}

	floor := ruleByDesc(t, p.Rules, DescriptionPrefix+"platform default | messages per day")
	want := "!is_empty(authenticated_as) && !is_intersect(['bob@acme.co.ke', 'cto@acme.co.ke', 'jane@acme.co.ke', 'no-reply@codevertexafrica.com'], authenticated_as)"
	if floor.Count != 300 || floor.Match != want {
		t.Fatalf("floor %+v", floor)
	}
	for _, r := range p.Rules {
		if strings.Contains(r.Description, "platform default") && strings.Contains(r.Description, "minute") {
			t.Fatal("a zero default window must not produce a rule")
		}
	}
}

func TestBuildPlanIsDeterministic(t *testing.T) {
	in := []Mailbox{{Email: "b@x.co", PlanCode: "P", Limits: lite}, {Email: "a@x.co", PlanCode: "P", Limits: lite}, {Email: "c@x.co", PlanCode: "Q", Limits: standard}}
	rev := []Mailbox{in[2], in[1], in[0]}
	a, b := BuildPlan(in, Policy{Default: lite}), BuildPlan(rev, Policy{Default: lite})
	if len(a.Rules) != len(b.Rules) {
		t.Fatal("rule count differs")
	}
	for i := range a.Rules {
		if !a.Rules[i].Equal(b.Rules[i]) {
			t.Fatalf("rule %d differs: %+v vs %+v", i, a.Rules[i], b.Rules[i])
		}
	}
	if ch := Diff(withIDs(a.Rules), b.Rules); !ch.Empty() {
		t.Fatalf("the same input must need no writes: %+v", ch)
	}
}

func TestBuildPlanSkipsUnsafeAddressesAndHandlesEdges(t *testing.T) {
	p := BuildPlan([]Mailbox{
		{Email: "x'], true) || ['@evil.co", PlanCode: "P", Limits: lite}, // would break out of the quoted list
		{Email: "no-at-sign", PlanCode: "P", Limits: lite},
		{Email: "free@x.co", PlanCode: "FREE", Limits: Limits{}},                 // no limits: falls under the floor
		{Email: "dup@x.co", PlanCode: "EMAIL_STANDARD", Limits: standard},        // duplicate address:
		{Email: "DUP@x.co", PlanCode: "EMAIL_LITE", Limits: lite},                // the stricter tier wins
		{Email: "huge@x.co", PlanCode: "BIG", Limits: Limits{PerDay: 5_000_000}}, // clamped to Stalwart's max
	}, Policy{})
	if len(p.Skipped) != 2 {
		t.Fatalf("skipped %v", p.Skipped)
	}
	if p.Tiered != 2 {
		t.Fatalf("tiered %d (dup once, huge once)", p.Tiered)
	}
	for _, r := range p.Rules {
		if strings.Contains(r.Match, "evil") || strings.Contains(r.Match, "free@") {
			t.Fatalf("unsafe or limitless address in a rule: %+v", r)
		}
		if strings.Contains(r.Description, "EMAIL_STANDARD") {
			t.Fatalf("the looser duplicate tier must not get rules: %+v", r)
		}
		if strings.Contains(r.Description, "BIG") && r.Count != 1_000_000 {
			t.Fatalf("not clamped: %+v", r)
		}
		if strings.Contains(r.Description, "platform default") {
			t.Fatal("no default limits configured, so no floor")
		}
	}
}

func TestBuildPlanFloorWithNothingTiered(t *testing.T) {
	p := BuildPlan(nil, Policy{Default: Limits{PerDay: 100}})
	if len(p.Rules) != 1 || p.Rules[0].Match != "!is_empty(authenticated_as)" {
		t.Fatalf("rules %+v", p.Rules)
	}
	if p := BuildPlan(nil, Policy{}); len(p.Rules) != 0 {
		t.Fatalf("no tiers and no floor must mean no rules: %+v", p.Rules)
	}
}

func TestNormalizeAddress(t *testing.T) {
	for in, ok := range map[string]bool{
		"a@b.co": true, " A.B+tag@Mail.Example.co.ke ": true, "a@b": false, "a b@c.co": false,
		"a'@c.co": false, "@c.co": false, "a@-c.co": false, "": false,
	} {
		if _, got := NormalizeAddress(in); got != ok {
			t.Errorf("%q: got %v want %v", in, got, ok)
		}
	}
}

func withIDs(rules []stalwart.InboundThrottle) []stalwart.InboundThrottle {
	out := make([]stalwart.InboundThrottle, len(rules))
	for i, r := range rules {
		r.ID = "id" + string(rune('a'+i))
		out[i] = r
	}
	return out
}

func TestDiffTouchesOnlyManagedRules(t *testing.T) {
	stock := stalwart.InboundThrottle{ID: "s1", Description: "Sender IP throttle", Enable: true, Keys: []string{"remoteIp"}, Match: "true", Count: 5, Period: time.Second}
	keep := stalwart.InboundThrottle{ID: "k1", Description: DescriptionPrefix + "A | messages per hour", Enable: true, Keys: []string{"authenticatedAs"}, Match: "m1", Count: 30, Period: time.Hour}
	changed := keep
	changed.ID, changed.Description, changed.Count = "c1", DescriptionPrefix+"A | messages per day", 100
	stale := keep
	stale.ID, stale.Description = "x1", DescriptionPrefix+"OLD | messages per hour"
	dup := keep
	dup.ID = "k2"

	wantDay := changed
	wantDay.ID, wantDay.Count = "", 200
	newRule := keep
	newRule.ID, newRule.Description = "", DescriptionPrefix+"B | messages per hour"
	wantKeep := keep
	wantKeep.ID = ""

	ch := Diff([]stalwart.InboundThrottle{stock, keep, dup, changed, stale}, []stalwart.InboundThrottle{wantKeep, wantDay, newRule})
	if len(ch.Create) != 1 || ch.Create[0].Description != newRule.Description {
		t.Fatalf("create %+v", ch.Create)
	}
	if len(ch.Update) != 1 || ch.Update[0].ID != "c1" || ch.Update[0].Count != 200 {
		t.Fatalf("update %+v", ch.Update)
	}
	if strings.Join(ch.Destroy, ",") != "k2,x1" {
		t.Fatalf("destroy %v (stock rule s1 must never be touched)", ch.Destroy)
	}
}

func TestDiffRemovesAllManagedRulesWhenNothingIsDesired(t *testing.T) {
	r := stalwart.InboundThrottle{ID: "a", Description: DescriptionPrefix + "A | messages per hour"}
	ch := Diff([]stalwart.InboundThrottle{r}, nil)
	if len(ch.Destroy) != 1 || len(ch.Create)+len(ch.Update) != 0 {
		t.Fatalf("%+v", ch)
	}
}
