package main

import (
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// MATERIAL_FLOW_CONTROL_MODE defaults to off and an unset environment keeps
// every retry knob at the plan's D7/Q1 default (plan 05b, Task 7).
func TestLoadBootConfig_TransportDefaultsAreOffAndTheQ1Numbers(t *testing.T) {
	cfg, err := loadBootConfig(validEnv(nil))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	tc := cfg.transport
	if tc.config.Mode != usecases.TransportModeOff || tc.config.Enabled() {
		t.Fatalf("mode = %q, want off by default", tc.config.Mode)
	}
	if tc.consumerGroup != "fulfillment-execution.material-flow-control-events" {
		t.Errorf("group = %q", tc.consumerGroup)
	}
	want := usecases.DefaultTransportRetryConfig()
	got := tc.config.Retry
	if got.MaxAttempts != want.MaxAttempts || got.AttemptDeadline != want.AttemptDeadline || len(got.NewAttemptBackoff) != 3 ||
		got.NewAttemptBackoff[0] != 30*time.Second || got.NewAttemptBackoff[1] != 2*time.Minute || got.NewAttemptBackoff[2] != 10*time.Minute {
		t.Errorf("retry = %+v, want the defaults %+v", got, want)
	}
}

func TestLoadBootConfig_TransportHTTPModeReadsEveryKnob(t *testing.T) {
	cfg, err := loadBootConfig(validEnv(map[string]string{
		"MATERIAL_FLOW_CONTROL_MODE":           " HTTP ",
		"MATERIAL_FLOW_CONTROL_BASE_URL":       "http://mfc.invalid",
		"MATERIAL_FLOW_CONTROL_CONSUMER_GROUP": "g-mfc",
		"MATERIAL_FLOW_CONTROL_PICK_STATION":   " PK1 ",
		"TRANSPORT_MAX_ATTEMPTS":               "2",
		"TRANSPORT_ATTEMPT_DEADLINE":           "90s",
		"TRANSPORT_RETRY_BACKOFF":              "5s, 1m",
	}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	tc := cfg.transport
	if !tc.config.Enabled() || tc.baseURL != "http://mfc.invalid" || tc.consumerGroup != "g-mfc" || tc.pickStation != "PK1" {
		t.Fatalf("transport = %+v", tc)
	}
	r := tc.config.Retry
	if r.MaxAttempts != 2 || r.AttemptDeadline != 90*time.Second || len(r.NewAttemptBackoff) != 2 || r.NewAttemptBackoff[1] != time.Minute {
		t.Errorf("retry = %+v", r)
	}
	if err := tc.config.Validate(); err != nil {
		t.Errorf("the parsed config must validate: %v", err)
	}
}

// Every bad value is a boot error naming its variable (env values >= 1).
func TestLoadBootConfig_TransportBadValuesNameTheirVariable(t *testing.T) {
	http := map[string]string{"MATERIAL_FLOW_CONTROL_MODE": "http", "MATERIAL_FLOW_CONTROL_BASE_URL": "http://mfc.invalid"}
	with := func(kv ...string) map[string]string {
		m := map[string]string{}
		for k, v := range http {
			m[k] = v
		}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return m
	}
	cases := []struct {
		name string
		set  map[string]string
		want string
	}{
		{"permissive is not offered", map[string]string{"MATERIAL_FLOW_CONTROL_MODE": "permissive"}, "MATERIAL_FLOW_CONTROL_MODE"},
		{"unknown mode", map[string]string{"MATERIAL_FLOW_CONTROL_MODE": "grpc"}, "MATERIAL_FLOW_CONTROL_MODE"},
		{"http without a base url", map[string]string{"MATERIAL_FLOW_CONTROL_MODE": "http"}, "MATERIAL_FLOW_CONTROL_BASE_URL"},
		{"http with a blank base url", with("MATERIAL_FLOW_CONTROL_BASE_URL", "  "), "MATERIAL_FLOW_CONTROL_BASE_URL"},
		{"http base url without a scheme", with("MATERIAL_FLOW_CONTROL_BASE_URL", "mfc"), "MATERIAL_FLOW_CONTROL_BASE_URL"},
		{"http base url with a typo scheme", with("MATERIAL_FLOW_CONTROL_BASE_URL", "http//x"), "MATERIAL_FLOW_CONTROL_BASE_URL"},
		{"http base url with a foreign scheme", with("MATERIAL_FLOW_CONTROL_BASE_URL", "ftp://x"), "MATERIAL_FLOW_CONTROL_BASE_URL"},
		{"http base url without a host", with("MATERIAL_FLOW_CONTROL_BASE_URL", "http://"), "MATERIAL_FLOW_CONTROL_BASE_URL"},
		{"max attempts zero", with("TRANSPORT_MAX_ATTEMPTS", "0"), "TRANSPORT_MAX_ATTEMPTS"},
		{"max attempts negative", with("TRANSPORT_MAX_ATTEMPTS", "-1"), "TRANSPORT_MAX_ATTEMPTS"},
		{"max attempts not a number", with("TRANSPORT_MAX_ATTEMPTS", "three"), "TRANSPORT_MAX_ATTEMPTS"},
		{"deadline zero", with("TRANSPORT_ATTEMPT_DEADLINE", "0s"), "TRANSPORT_ATTEMPT_DEADLINE"},
		{"deadline negative", with("TRANSPORT_ATTEMPT_DEADLINE", "-5s"), "TRANSPORT_ATTEMPT_DEADLINE"},
		{"deadline garbage", with("TRANSPORT_ATTEMPT_DEADLINE", "soon"), "TRANSPORT_ATTEMPT_DEADLINE"},
		{"backoff step zero", with("TRANSPORT_RETRY_BACKOFF", "30s,0s,10m"), "TRANSPORT_RETRY_BACKOFF"},
		{"backoff step negative", with("TRANSPORT_RETRY_BACKOFF", "30s,-1m,10m"), "TRANSPORT_RETRY_BACKOFF"},
		{"backoff step garbage", with("TRANSPORT_RETRY_BACKOFF", "30s,x"), "TRANSPORT_RETRY_BACKOFF"},
		{"backoff shorter than max attempts - 1", with("TRANSPORT_MAX_ATTEMPTS", "4", "TRANSPORT_RETRY_BACKOFF", "30s,2m"), "TRANSPORT_RETRY_BACKOFF"},
		// The knobs are validated in every mode: a typo must not wait for the flip.
		{"off mode still refuses a bad knob", map[string]string{"TRANSPORT_MAX_ATTEMPTS": "0"}, "TRANSPORT_MAX_ATTEMPTS"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadBootConfig(validEnv(tc.set))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to name %q", err, tc.want)
			}
		})
	}
}

// off needs neither a URL nor a group, and a stray URL in off mode is fine.
func TestLoadBootConfig_TransportOffNeedsNothing(t *testing.T) {
	for _, set := range []map[string]string{
		{"MATERIAL_FLOW_CONTROL_MODE": "off"},
		{"MATERIAL_FLOW_CONTROL_MODE": "OFF", "MATERIAL_FLOW_CONTROL_BASE_URL": ""},
		{"MATERIAL_FLOW_CONTROL_BASE_URL": "http://mfc.invalid"},
	} {
		cfg, err := loadBootConfig(validEnv(set))
		if err != nil || cfg.transport.config.Enabled() {
			t.Errorf("%v: cfg.enabled=%v err=%v", set, cfg.transport.config.Enabled(), err)
		}
	}
}
