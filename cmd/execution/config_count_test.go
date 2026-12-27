package main

import "testing"

func TestParseCountTasksMode(t *testing.T) {
	for raw, want := range map[string]bool{"": false, "off": false, "on": true} {
		if got, err := parseCountTasksMode(raw); err != nil || got != want {
			t.Errorf("parseCountTasksMode(%q) = %v, %v; want %v", raw, got, err, want)
		}
	}
	if _, err := parseCountTasksMode("ON"); err == nil {
		t.Error("a typo must fail the boot")
	}
}
