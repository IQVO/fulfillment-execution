package usecases_test

import (
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

var policyNow = time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)

func policyInput(code string, attempt int) usecases.TransportPolicyInput {
	return usecases.TransportPolicyInput{
		Failure:          usecases.TransportFailure{Code: code},
		Attempt:          attempt,
		AttemptStartedAt: policyNow,
		Now:              policyNow,
		Cfg:              usecases.DefaultTransportRetryConfig(),
	}
}

// D7: the three retry-with-a-new-id outcomes (422 or fact, spelled either
// way) and the backoff 30s -> 2m -> 10m, then the stall at MaxAttempts.
func TestNextTransportAction_OutcomeRetriesWithNewIdThenStalls(t *testing.T) {
	codes := []string{"unknown-container", "container-busy", "subsystem-unavailable",
		"UNKNOWN_CONTAINER", "CONTAINER_BUSY", "SUBSYSTEM_UNAVAILABLE", "SUBSYSTEM_FAULT", "TIMEOUT"}
	wantAfter := map[int]time.Duration{1: 30 * time.Second, 2: 2 * time.Minute}
	for _, code := range codes {
		for attempt := 1; attempt <= 3; attempt++ {
			got := usecases.NextTransportAction(policyInput(code, attempt))
			if attempt < 3 {
				if got.Kind != usecases.EnqueueNewAttempt || got.After != wantAfter[attempt] {
					t.Errorf("%s attempt %d: want EnqueueNewAttempt after %v, got %+v", code, attempt, wantAfter[attempt], got)
				}
				continue
			}
			if got.Kind != usecases.Stall || got.Unknown {
				t.Errorf("%s attempt 3 (== MaxAttempts): want Stall, got %+v", code, got)
			}
		}
	}
}

func TestNextTransportAction_ThirdBackoffIsTenMinutes(t *testing.T) {
	in := policyInput("container-busy", 3)
	in.Cfg.MaxAttempts = 4
	got := usecases.NextTransportAction(in)
	if got.Kind != usecases.EnqueueNewAttempt || got.After != 10*time.Minute {
		t.Fatalf("attempt 3 of 4 must back off 10m, got %+v", got)
	}
	in.Attempt = 4
	in.Cfg.MaxAttempts = 9
	if got := usecases.NextTransportAction(in); got.After != 10*time.Minute {
		t.Fatalf("beyond the curve the last step repeats, got %+v", got)
	}
}

// D7: nothing retries for these; the request or the wiring is wrong.
func TestNextTransportAction_FinalCodesStallAtOnce(t *testing.T) {
	codes := []string{"destination-unreachable", "DESTINATION_UNREACHABLE", "bad-request", "invalid-parameter",
		"transport-request-conflict", "transport-request-expired", "idempotency-key-required",
		"idempotency-key-invalid", "idempotency-key-reused", "CLARIFICATION"}
	for _, code := range codes {
		got := usecases.NextTransportAction(policyInput(code, 1))
		if got.Kind != usecases.Stall || got.Unknown {
			t.Errorf("%s: want a known Stall at attempt 1, got %+v", code, got)
		}
	}
}

func TestNextTransportAction_UnknownCodeFailsClosed(t *testing.T) {
	got := usecases.NextTransportAction(policyInput("brand-new-refusal", 1))
	if got.Kind != usecases.Stall || !got.Unknown {
		t.Fatalf("an unknown code must stall and be flagged Unknown, got %+v", got)
	}
}

func TestNextTransportAction_CancelledSettlesWithoutEscalation(t *testing.T) {
	got := usecases.NextTransportAction(policyInput("CANCELLED", 1))
	if got.Kind != usecases.Settle {
		t.Fatalf("a CANCELLED fact ends the saga quietly, got %+v", got)
	}
}

func TestNextTransportAction_StallReasonIsTheLastCode(t *testing.T) {
	got := usecases.NextTransportAction(policyInput("destination-unreachable", 1))
	if got.Reason != "DESTINATION_UNREACHABLE" {
		t.Fatalf("reason must be the canonical upper-case code, got %q", got.Reason)
	}
	got = usecases.NextTransportAction(policyInput("container-busy", 3))
	if got.Reason != "CONTAINER_BUSY" || got.Detail == "" {
		t.Fatalf("an exhausted outcome stalls with its code and a detail, got %+v", got)
	}
}

func transient(attempt, tries int, started, now time.Time) usecases.TransportPolicyInput {
	in := policyInput("", attempt)
	in.Failure = usecases.TransportFailure{Transient: true}
	in.SameKeyTries = tries
	in.AttemptStartedAt, in.Now = started, now
	return in
}

// D7: a transient failure retries the SAME id and key, 1s -> 30s capped.
func TestNextTransportAction_TransientRetriesSameKeyWithCappedBackoff(t *testing.T) {
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	for i, w := range want {
		got := usecases.NextTransportAction(transient(1, i+1, policyNow, policyNow.Add(time.Duration(i)*time.Second)))
		if got.Kind != usecases.RetrySameKey || got.After != w {
			t.Errorf("try %d: want RetrySameKey after %v, got %+v", i+1, w, got)
		}
	}
}

// Carry (Task 2 review): the deadline is measured from the PERSISTED row's
// start, so a "now" far past it spends the attempt however fresh the
// process is.
func TestNextTransportAction_DeadlineMeasuredFromPersistedStart(t *testing.T) {
	started := policyNow.Add(-299 * time.Second)
	got := usecases.NextTransportAction(transient(1, 4, started, policyNow))
	if got.Kind != usecases.RetrySameKey {
		t.Fatalf("299s into a 300s window still retries, got %+v", got)
	}
	if got.After != time.Second {
		t.Fatalf("the last retry is capped to the remaining window (1s), got %v", got.After)
	}
	started = policyNow.Add(-300 * time.Second)
	got = usecases.NextTransportAction(transient(1, 4, started, policyNow))
	if got.Kind != usecases.EnqueueNewAttempt || got.After != 30*time.Second {
		t.Fatalf("at the deadline the attempt is spent: new attempt after 30s, got %+v", got)
	}
	got = usecases.NextTransportAction(transient(3, 9, started, policyNow))
	if got.Kind != usecases.Stall || got.Reason != "ATTEMPT_DEADLINE" {
		t.Fatalf("a spent last attempt stalls with ATTEMPT_DEADLINE, got %+v", got)
	}
}

func TestNextTransportAction_JitterIsAppliedToNewAttemptBackoffOnly(t *testing.T) {
	in := policyInput("container-busy", 1)
	in.Cfg.Jitter = func(d time.Duration) time.Duration { return d + 5*time.Second }
	if got := usecases.NextTransportAction(in); got.After != 35*time.Second {
		t.Fatalf("jitter must apply to the inter-attempt backoff, got %v", got.After)
	}
	tr := transient(1, 1, policyNow, policyNow)
	tr.Cfg.Jitter = in.Cfg.Jitter
	if got := usecases.NextTransportAction(tr); got.After != time.Second {
		t.Fatalf("same-key backoff is exact, got %v", got.After)
	}
}

func TestTransportRetryConfig_RefusesZeroAndNegative(t *testing.T) {
	if err := usecases.DefaultTransportRetryConfig().Validate(); err != nil {
		t.Fatalf("defaults must validate: %v", err)
	}
	mutators := map[string]func(*usecases.TransportRetryConfig){
		"max attempts zero":       func(c *usecases.TransportRetryConfig) { c.MaxAttempts = 0 },
		"max attempts negative":   func(c *usecases.TransportRetryConfig) { c.MaxAttempts = -1 },
		"empty backoff":           func(c *usecases.TransportRetryConfig) { c.NewAttemptBackoff = nil },
		"zero backoff step":       func(c *usecases.TransportRetryConfig) { c.NewAttemptBackoff = []time.Duration{0} },
		"negative backoff step":   func(c *usecases.TransportRetryConfig) { c.NewAttemptBackoff = []time.Duration{-time.Second} },
		"zero same-key initial":   func(c *usecases.TransportRetryConfig) { c.SameKeyInitial = 0 },
		"same-key max below init": func(c *usecases.TransportRetryConfig) { c.SameKeyMax = time.Millisecond },
		"zero deadline":           func(c *usecases.TransportRetryConfig) { c.AttemptDeadline = 0 },
		"negative deadline":       func(c *usecases.TransportRetryConfig) { c.AttemptDeadline = -time.Second },
	}
	for name, mutate := range mutators {
		c := usecases.DefaultTransportRetryConfig()
		mutate(&c)
		if err := c.Validate(); err == nil {
			t.Errorf("%s must be refused at construction", name)
		}
	}
}

func TestDefaultTransportRetryConfig_IsTheD7Defaults(t *testing.T) {
	c := usecases.DefaultTransportRetryConfig()
	if c.MaxAttempts != 3 || c.AttemptDeadline != 300*time.Second ||
		c.SameKeyInitial != time.Second || c.SameKeyMax != 30*time.Second ||
		len(c.NewAttemptBackoff) != 3 || c.NewAttemptBackoff[0] != 30*time.Second ||
		c.NewAttemptBackoff[1] != 2*time.Minute || c.NewAttemptBackoff[2] != 10*time.Minute {
		t.Fatalf("defaults drifted from D7/Q1: %+v", c)
	}
}
