package usecases

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// TransportRetryConfig is the D7 retry policy of plan 05b (Q1 defaults):
// how many attempts a task gets (each with a NEW transport_request_id), the
// backoff between attempts, the same-key retry curve for a transient
// failure and the attempt deadline that bounds it.
type TransportRetryConfig struct {
	// MaxAttempts is TRANSPORT_MAX_ATTEMPTS (default 3).
	MaxAttempts int
	// NewAttemptBackoff is TRANSPORT_RETRY_BACKOFF: the wait before attempt
	// n+1 is element n-1 (the last element repeats). Default 30s, 2m, 10m.
	NewAttemptBackoff []time.Duration
	// SameKeyInitial and SameKeyMax are the transient same-key retry curve
	// (default 1s doubling to a 30s cap).
	SameKeyInitial time.Duration
	SameKeyMax     time.Duration
	// AttemptDeadline is TRANSPORT_ATTEMPT_DEADLINE (default 300s): the
	// same-key retry window of one attempt, measured from the PERSISTED
	// command row's CreatedAt — never from process-local state.
	AttemptDeadline time.Duration
	// Jitter, when set, spreads the inter-attempt backoff. It is never
	// applied to the same-key curve. Nil means exact.
	Jitter func(time.Duration) time.Duration
}

// DefaultTransportRetryConfig returns the D7/Q1 defaults.
func DefaultTransportRetryConfig() TransportRetryConfig {
	return TransportRetryConfig{
		MaxAttempts:       3,
		NewAttemptBackoff: []time.Duration{30 * time.Second, 2 * time.Minute, 10 * time.Minute},
		SameKeyInitial:    time.Second,
		SameKeyMax:        30 * time.Second,
		AttemptDeadline:   300 * time.Second,
	}
}

// ErrInvalidTransportRetryConfig is returned by Validate for a zero or
// negative value (refused at construction, never silently defaulted).
var ErrInvalidTransportRetryConfig = errors.New("usecases: invalid transport retry config")

// Validate refuses zero and negative values.
func (c TransportRetryConfig) Validate() error {
	switch {
	case c.MaxAttempts < 1:
		return fmt.Errorf("%w: max attempts %d", ErrInvalidTransportRetryConfig, c.MaxAttempts)
	case len(c.NewAttemptBackoff) == 0:
		return fmt.Errorf("%w: no retry backoff", ErrInvalidTransportRetryConfig)
	case c.SameKeyInitial <= 0 || c.SameKeyMax < c.SameKeyInitial:
		return fmt.Errorf("%w: same-key curve %v..%v", ErrInvalidTransportRetryConfig, c.SameKeyInitial, c.SameKeyMax)
	case c.AttemptDeadline <= 0:
		return fmt.Errorf("%w: attempt deadline %v", ErrInvalidTransportRetryConfig, c.AttemptDeadline)
	}
	for _, d := range c.NewAttemptBackoff {
		if d <= 0 {
			return fmt.Errorf("%w: backoff step %v", ErrInvalidTransportRetryConfig, d)
		}
	}
	return nil
}

// TransportActionKind is what the policy decides.
type TransportActionKind string

const (
	// EnqueueNewAttempt: end the attempt, mint <taskId>-attempt-<n+1>
	// with a new key and dispatch it After the backoff.
	EnqueueNewAttempt TransportActionKind = "EnqueueNewAttempt"
	// RetrySameKey: re-send the SAME request id and key After the delay.
	RetrySameKey TransportActionKind = "RetrySameKey"
	// Stall: no more attempts; publish TaskTransportExhausted.
	Stall TransportActionKind = "Stall"
	// Settle: the saga ended on purpose (a CANCELLED fact); nothing is
	// retried and nothing is escalated.
	Settle TransportActionKind = "Settle"
)

// TransportAction is the policy's decision.
type TransportAction struct {
	Kind  TransportActionKind
	After time.Duration
	// Reason (canonical upper-case code) and Detail are set for Stall.
	Reason string
	Detail string
	// Unknown marks a fail-closed Stall on a code the policy does not
	// know: the caller logs it at ERROR.
	Unknown bool
}

// TransportFailure is what ended (or failed to start) an attempt: a
// refusal/failure code (refusal catalogue slug, MFC reason, or fact
// reason, in either spelling), or a transient failure.
type TransportFailure struct {
	Code      string
	Transient bool
}

// TransportPolicyInput is everything NextTransportAction decides on.
type TransportPolicyInput struct {
	Failure TransportFailure
	// Attempt is the CURRENT attempt number (1-based).
	Attempt int
	// SameKeyTries is the count of dispatch tries made on the current
	// command row (the persisted Attempts), this failure included.
	SameKeyTries int
	// AttemptStartedAt is the persisted command row's CreatedAt.
	AttemptStartedAt time.Time
	Now              time.Time
	Cfg              TransportRetryConfig
}

// reasonAttemptDeadline is the reason of an attempt spent by the same-key
// window.
const reasonAttemptDeadline = "ATTEMPT_DEADLINE"

// canonicalCode maps any spelling ("unknown-container", "UNKNOWN_CONTAINER")
// to the upper-case underscore form.
func canonicalCode(code string) string {
	return strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(code), "-", "_"))
}

// retryWithNewID are the OUTCOME/failure codes an attempt may be retried
// for with a NEW id (D7, Q2).
var retryWithNewID = map[string]bool{
	"UNKNOWN_CONTAINER": true, "CONTAINER_BUSY": true, "SUBSYSTEM_UNAVAILABLE": true,
	"SUBSYSTEM_FAULT": true, "TIMEOUT": true, reasonAttemptDeadline: true,
}

// stallAtOnce are the codes that never retry: the request or the wiring is
// wrong (D7), or MFC sent the container to clarification.
var stallAtOnce = map[string]bool{
	"DESTINATION_UNREACHABLE": true, "BAD_REQUEST": true, "INVALID_PARAMETER": true,
	"TRANSPORT_REQUEST_CONFLICT": true, "TRANSPORT_REQUEST_EXPIRED": true,
	"IDEMPOTENCY_KEY_REQUIRED": true, "IDEMPOTENCY_KEY_INVALID": true, "IDEMPOTENCY_KEY_REUSED": true,
	"CLARIFICATION": true,
}

// NextTransportAction is the D7 policy as a pure function: what to do after
// an attempt failed. Unknown codes stall (fail closed).
func NextTransportAction(in TransportPolicyInput) TransportAction {
	if in.Failure.Transient {
		elapsed := in.Now.Sub(in.AttemptStartedAt)
		if elapsed < in.Cfg.AttemptDeadline {
			return TransportAction{Kind: RetrySameKey, After: sameKeyDelay(in, elapsed)}
		}
		return newAttemptOrStall(in, reasonAttemptDeadline)
	}
	code := canonicalCode(in.Failure.Code)
	switch {
	case code == "CANCELLED":
		return TransportAction{Kind: Settle, Reason: code}
	case retryWithNewID[code]:
		return newAttemptOrStall(in, code)
	case stallAtOnce[code]:
		return TransportAction{Kind: Stall, Reason: code, Detail: "not retryable: " + code}
	default:
		return TransportAction{Kind: Stall, Reason: code, Detail: "unknown transport failure code, failing closed", Unknown: true}
	}
}

// sameKeyDelay is initial*2^(tries-1) capped at SameKeyMax and at the
// time left in the attempt window, so the last try lands on the deadline.
func sameKeyDelay(in TransportPolicyInput, elapsed time.Duration) time.Duration {
	d := in.Cfg.SameKeyInitial
	for i := 1; i < in.SameKeyTries && d < in.Cfg.SameKeyMax; i++ {
		d *= 2
	}
	return min(d, in.Cfg.SameKeyMax, in.Cfg.AttemptDeadline-elapsed)
}

func newAttemptOrStall(in TransportPolicyInput, code string) TransportAction {
	if in.Attempt >= in.Cfg.MaxAttempts {
		return TransportAction{Kind: Stall, Reason: code,
			Detail: fmt.Sprintf("attempts exhausted (%d of %d), last failure %s", in.Attempt, in.Cfg.MaxAttempts, code)}
	}
	steps := in.Cfg.NewAttemptBackoff
	after := steps[min(max(in.Attempt-1, 0), len(steps)-1)]
	if in.Cfg.Jitter != nil {
		after = in.Cfg.Jitter(after)
	}
	return TransportAction{Kind: EnqueueNewAttempt, After: after, Reason: code}
}
