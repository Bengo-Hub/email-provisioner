// Package sendlimits enforces each VexMail plan's outbound sending limits on the mail server.
//
// subscriptions-api owns the limits (EmailPlan.features_json, copied onto each licence). This
// package reads them per mailbox and keeps one set of Stalwart x:MtaInboundThrottle rules per tier:
// each rule is keyed on the authenticated account and matches the tier's mailboxes by address. A
// platform-wide floor covers every other signed-in sender except a configured exempt list (the
// platform's own no-reply and support senders). Unauthenticated inbound mail never matches.
//
// Mechanism and limits proven on a copy of production (rehearsal 3, 2026-12-01): over a limit,
// JMAP and SMTP submission both get "452 4.4.5 Rate limit exceeded" (a temporary failure); rules
// take effect after ReloadSettings, without a restart.
package sendlimits

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/bengobox/email-provisioner/internal/platform/stalwart"
)

// DescriptionPrefix marks the rules this package owns. Rules without it (Stalwart's stock rules,
// anything an admin adds by hand) are never touched.
const DescriptionPrefix = "VexMail limit | "

// Limits is one tier's limits; 0 means no limit for that window.
type Limits struct {
	PerMinute        int `json:"max_per_minute_sends"`
	PerHour          int `json:"max_hourly_sends"`
	PerDay           int `json:"max_daily_sends"`
	RecipientsPerDay int `json:"max_recipients_per_day"`
}

// IsZero reports limits that set nothing.
func (l Limits) IsZero() bool { return l == Limits{} }

// Mailbox is one licensed address and its plan's limits (subscriptions-api's sending-limits list).
type Mailbox struct {
	Email    string `json:"email"`
	PlanCode string `json:"plan_code"`
	Limits   Limits `json:"limits"`
}

// Policy is the platform side: the floor for signed-in senders outside every tier, and the
// addresses the floor never applies to.
type Policy struct {
	Default Limits
	Exempt  []string
}

// Stalwart's rate counter key is a hash of the account, the period and the count, not of the rule.
// Two rules with the same period and count would share one counter for an account, so the
// recipients-per-day rule uses a period one second longer than a day: a plan whose daily messages
// and daily recipients are equal still gets two separate counters.
const (
	minute        = time.Minute
	hour          = time.Hour
	day           = 24 * time.Hour
	recipientsDay = 24*time.Hour + time.Second
)

// window is one rule of a tier.
type window struct {
	label  string
	count  func(Limits) int
	period time.Duration
	// perRecipient puts the rule at the RCPT stage, so each recipient counts once.
	perRecipient bool
}

var windows = []window{
	{"messages per minute", func(l Limits) int { return l.PerMinute }, minute, false},
	{"messages per hour", func(l Limits) int { return l.PerHour }, hour, false},
	{"messages per day", func(l Limits) int { return l.PerDay }, day, false},
	{"recipients per day", func(l Limits) int { return l.RecipientsPerDay }, recipientsDay, true},
}

// maxRate is Stalwart's x:Rate.count maximum.
const maxRate = 1_000_000

// addressPattern admits only plain addresses, so an address can be placed between single quotes
// in a rule expression without any escaping. Anything else is skipped and reported.
var addressPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._+\-]*@[a-z0-9](?:[a-z0-9\-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9\-]*[a-z0-9])?)+$`)

// NormalizeAddress lower-cases and trims an address and reports whether it is safe to use.
func NormalizeAddress(s string) (string, bool) {
	a := strings.ToLower(strings.TrimSpace(s))
	return a, len(a) <= 254 && addressPattern.MatchString(a)
}

// tier is one group of mailboxes with the same plan and limits.
type tier struct {
	name    string
	limits  Limits
	members []string
}

// Plan is the desired rule set and what was left out.
type Plan struct {
	Rules []stalwart.InboundThrottle
	// Skipped lists addresses that were not usable, with the reason.
	Skipped []string
	// Tiered is how many mailboxes landed in a tier.
	Tiered int
}

// BuildPlan turns the mailbox list and the platform policy into the managed rules. It is pure and
// deterministic: the same input always gives the same rules in the same order, so a reconcile with
// nothing new writes nothing.
func BuildPlan(mailboxes []Mailbox, policy Policy) Plan {
	var p Plan
	chosen := map[string]Mailbox{}
	for _, m := range mailboxes {
		addr, ok := NormalizeAddress(m.Email)
		if !ok {
			p.Skipped = append(p.Skipped, fmt.Sprintf("%q: not a plain address", m.Email))
			continue
		}
		m.Email = addr
		m.Limits = clampLimits(m.Limits)
		if m.Limits.IsZero() {
			// A plan with no limits leaves the mailbox under the platform floor.
			continue
		}
		if prev, dup := chosen[addr]; dup && !stricter(m.Limits, prev.Limits) {
			continue
		}
		chosen[addr] = m
	}

	byName := map[string]*tier{}
	for _, m := range chosen {
		name := tierName(m.PlanCode, m.Limits)
		t := byName[name]
		if t == nil {
			t = &tier{name: name, limits: m.Limits}
			byName[name] = t
		}
		t.members = append(t.members, m.Email)
	}
	names := make([]string, 0, len(byName))
	for n := range byName {
		names = append(names, n)
	}
	sort.Strings(names)

	var tiered []string
	for _, n := range names {
		t := byName[n]
		sort.Strings(t.members)
		tiered = append(tiered, t.members...)
		p.Rules = append(p.Rules, rulesFor(t.name, t.limits, "is_intersect("+addressList(t.members)+", authenticated_as)")...)
	}
	p.Tiered = len(tiered)

	if def := clampLimits(policy.Default); !def.IsZero() {
		outside := append([]string(nil), tiered...)
		for _, e := range policy.Exempt {
			if a, ok := NormalizeAddress(e); ok {
				outside = append(outside, a)
			} else if strings.TrimSpace(e) != "" {
				p.Skipped = append(p.Skipped, fmt.Sprintf("exempt %q: not a plain address", e))
			}
		}
		outside = dedupSorted(outside)
		match := "!is_empty(authenticated_as)"
		if len(outside) > 0 {
			match += " && !is_intersect(" + addressList(outside) + ", authenticated_as)"
		}
		p.Rules = append(p.Rules, rulesFor("platform default", def, match)...)
	}
	return p
}

// rulesFor builds one rule per window the limits set.
func rulesFor(name string, l Limits, match string) []stalwart.InboundThrottle {
	var out []stalwart.InboundThrottle
	for _, w := range windows {
		n := w.count(l)
		if n <= 0 {
			continue
		}
		m := match
		if w.perRecipient {
			// Naming rcpt moves the rule to the RCPT stage; the key stays the account, so the
			// count is recipients per account.
			m = "!is_empty(rcpt) && " + match
		}
		out = append(out, stalwart.InboundThrottle{
			Description: DescriptionPrefix + name + " | " + w.label,
			Enable:      true,
			Keys:        []string{"authenticatedAs"},
			Match:       m,
			Count:       n,
			Period:      w.period,
		})
	}
	return out
}

// tierName is unique per plan and limits, so a plan whose limits change (or two seats sold at
// different limits) gets its own rules.
func tierName(code string, l Limits) string {
	code = strings.TrimSpace(code)
	if code == "" {
		code = "no plan code"
	}
	return fmt.Sprintf("%s (%d/min, %d/h, %d/day, %d recipients/day)", code, l.PerMinute, l.PerHour, l.PerDay, l.RecipientsPerDay)
}

func clampLimits(l Limits) Limits {
	c := func(n int) int {
		if n <= 0 {
			return 0
		}
		if n > maxRate {
			return maxRate
		}
		return n
	}
	return Limits{PerMinute: c(l.PerMinute), PerHour: c(l.PerHour), PerDay: c(l.PerDay), RecipientsPerDay: c(l.RecipientsPerDay)}
}

// stricter reports whether a is stricter than b, comparing day, hour, minute and recipients in
// turn; 0 (no limit) is the loosest.
func stricter(a, b Limits) bool {
	val := func(n int) int {
		if n == 0 {
			return maxRate + 1
		}
		return n
	}
	pairs := [][2]int{{a.PerDay, b.PerDay}, {a.PerHour, b.PerHour}, {a.PerMinute, b.PerMinute}, {a.RecipientsPerDay, b.RecipientsPerDay}}
	for _, p := range pairs {
		if val(p[0]) != val(p[1]) {
			return val(p[0]) < val(p[1])
		}
	}
	return false
}

func addressList(addrs []string) string {
	q := make([]string, len(addrs))
	for i, a := range addrs {
		q[i] = "'" + a + "'"
	}
	return "[" + strings.Join(q, ", ") + "]"
}

func dedupSorted(in []string) []string {
	sort.Strings(in)
	out := in[:0]
	for i, s := range in {
		if i == 0 || s != in[i-1] {
			out = append(out, s)
		}
	}
	return out
}

// Diff compares the server's rules with the desired ones. Only rules whose description starts
// with DescriptionPrefix are considered; a desired rule is matched to an existing one by its
// description. Duplicates of a managed description beyond the first are destroyed.
func Diff(existing []stalwart.InboundThrottle, desired []stalwart.InboundThrottle) stalwart.ThrottleChanges {
	var ch stalwart.ThrottleChanges
	have := map[string]stalwart.InboundThrottle{}
	for _, e := range existing {
		if !strings.HasPrefix(e.Description, DescriptionPrefix) {
			continue
		}
		if _, dup := have[e.Description]; dup {
			ch.Destroy = append(ch.Destroy, e.ID)
			continue
		}
		have[e.Description] = e
	}
	want := map[string]bool{}
	for _, d := range desired {
		want[d.Description] = true
		e, ok := have[d.Description]
		switch {
		case !ok:
			ch.Create = append(ch.Create, d)
		case !e.Equal(d):
			d.ID = e.ID
			ch.Update = append(ch.Update, d)
		}
	}
	for desc, e := range have {
		if !want[desc] {
			ch.Destroy = append(ch.Destroy, e.ID)
		}
	}
	sort.Strings(ch.Destroy)
	return ch
}
