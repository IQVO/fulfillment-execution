package main

import (
	"fmt"
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/system"
)

// CLAIM_REQUIRES_CHECKIN (ADR 0071) is a rule switch, not a tuning knob: a
// typo must fail the boot rather than silently run the permissive default.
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

// The composition root hands the rule to BOTH claim paths, task-claims
// and work-batches; unset keeps the code default false.
func TestBuildHandlers_ClaimRequiresCheckInReachesBothClaimPaths(t *testing.T) {
	for _, tc := range []struct {
		env  string
		want bool
	}{{"", false}, {"false", false}, {"true", true}} {
		t.Setenv("CLAIM_REQUIRES_CHECKIN", tc.env)
		rig := newTransportRig(t, transportBootConfig{})
		w, err := buildTransport(rig.deps)
		if err != nil {
			t.Fatal(err)
		}
		h := buildHandlers(rig.deps.storage, rig.deps.publisher, system.Clock{}, nil, nil, nil, nil,
			newCreateTask(rig.deps.storage, rig.deps.publisher, w.request), nil, quietLogger(), nil, w.request)
		if h.ClaimNext.RequireCheckIn != tc.want || h.FormWorkBatch.RequireCheckIn != tc.want {
			t.Fatalf("CLAIM_REQUIRES_CHECKIN=%q: claim=%v batch=%v, want %v", tc.env, h.ClaimNext.RequireCheckIn, h.FormWorkBatch.RequireCheckIn, tc.want)
		}
	}
}
