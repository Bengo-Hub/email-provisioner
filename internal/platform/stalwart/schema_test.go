package stalwart

import "testing"

func TestAliasEnabledFieldFollowsSchema(t *testing.T) {
	t.Setenv("STALWART_SCHEMA", "")
	if got := aliasEnabledField(); got != "enabled" {
		t.Fatalf("v0 default: got %q", got)
	}
	t.Setenv("STALWART_SCHEMA", "v1")
	if got := aliasEnabledField(); got != "enable" {
		t.Fatalf("v1: got %q", got)
	}
}
