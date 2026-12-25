package main

import (
	"fmt"
	"os"
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/system"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// CLAIM_REQUIRES_CHECKIN (ADR 0071) is a rule switch, not a tuning knob: a
// typo must fail the boot rather than silently run a rule the operator did
// not choose.
func TestLoadBootConfig_ClaimRequiresCheckIn(t *testing.T) {
	for _, v := range []string{"", "true", "false"} {
		if _, err := loadBootConfig(validEnv(map[string]string{"CLAIM_REQUIRES_CHECKIN": v})); err != nil {
			t.Fatalf("value %q: unexpected error %v", v, err)
		}
	}
	for _, v := range []string{"yes", "TRUE", "1", "on"} {
		_, err := loadBootConfig(validEnv(map[string]string{"CLAIM_REQUIRES_CHECKIN": v}))
		want := fmt.Sprintf("invalid configuration: CLAIM_REQUIRES_CHECKIN: %q is not true or false", v)
		if err == nil || err.Error() != want {
			t.Fatalf("value %q: err = %v, want %s", v, err, want)
		}
	}
}

// The code default is on (ADR 0071): an unset or empty variable refuses a
// claim at an empty station; only an explicit "false" turns the rule off.
func TestParseClaimRequiresCheckIn_DefaultIsOn(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  bool
	}{{"", true}, {"true", true}, {"false", false}} {
		got, err := parseClaimRequiresCheckIn(tc.value)
		if err != nil || got != tc.want {
			t.Fatalf("parseClaimRequiresCheckIn(%q) = %v, %v; want %v, nil", tc.value, got, err, tc.want)
		}
	}
}

// The composition root hands the rule to BOTH claim paths, task-claims
// and work-batches. Unset, empty and an invalid value (which only a test
// that builds handlers without booting can reach) keep the code default
// on; "false" is the operator's switch off.
func TestBuildHandlers_ClaimRequiresCheckInReachesBothClaimPaths(t *testing.T) {
	for _, tc := range []struct {
		name  string
		env   string
		unset bool
		want  bool
	}{
		{name: "unset", unset: true, want: true},
		{name: "empty", env: "", want: true},
		{name: "true", env: "true", want: true},
		{name: "false", env: "false", want: false},
		{name: "invalid", env: "yes", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("CLAIM_REQUIRES_CHECKIN", tc.env)
			if tc.unset {
				if err := os.Unsetenv("CLAIM_REQUIRES_CHECKIN"); err != nil {
					t.Fatal(err)
				}
			}
			rig := newTransportRig(t, transportBootConfig{})
			w, err := buildTransport(rig.deps)
			if err != nil {
				t.Fatal(err)
			}
			h := buildHandlers(rig.deps.storage, rig.deps.publisher, system.Clock{}, nil, nil, nil, nil,
				newCreateTask(rig.deps.storage, rig.deps.publisher, w.request), nil, quietLogger(), nil, w.request, usecases.EquipmentClaims{})
			if h.ClaimNext.RequireCheckIn != tc.want || h.FormWorkBatch.RequireCheckIn != tc.want {
				t.Fatalf("CLAIM_REQUIRES_CHECKIN=%q (unset %v): claim=%v batch=%v, want %v",
					tc.env, tc.unset, h.ClaimNext.RequireCheckIn, h.FormWorkBatch.RequireCheckIn, tc.want)
			}
		})
	}
}
