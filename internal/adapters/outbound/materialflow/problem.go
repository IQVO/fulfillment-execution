package materialflow

// RFC 9457 problem decoding and the replay-class mapping of material-flow-
// control's relationship-1 contract. The classes are the pinned OpenAPI's
// (testdata/material-flow-control.openapi.yaml; pinned_openapi_test.go
// asserts this table equals the pin): a class that drifts fails there.

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

// maxErrorBody caps how much of an error response is quoted.
const maxErrorBody = 512

type replayClass int

const (
	classFinal     replayClass = iota + 1 // a function of the request alone
	classOutcome                          // the answer to that id is final, a new id may try again
	classRetryable                        // the key is released, the same request may be sent again
)

// replayClasses maps a problem code to its class in the pinned contract.
var replayClasses = map[string]replayClass{
	"bad-request":                classFinal,
	"invalid-parameter":          classFinal,
	"transport-request-conflict": classFinal,
	"station-not-found":          classFinal,
	"unknown-location":           classFinal,
	"idempotency-key-required":   classFinal,
	"idempotency-key-invalid":    classFinal,
	"idempotency-key-reused":     classFinal,
	"transport-request-expired":  classFinal,
	"area-restriction-conflict":  classFinal,
	"area-already-restricted":    classFinal,
	"unknown-area":               classFinal,

	"unknown-container":       classOutcome,
	"container-busy":          classOutcome,
	"destination-unreachable": classOutcome,
	"subsystem-unavailable":   classOutcome,

	"transport-request-not-found": classRetryable,
	"container-track-not-found":   classRetryable,
	"area-restriction-not-found":  classRetryable,
	"transport-not-cancellable":   classRetryable,
	"transport-ended":             classRetryable,
	"not-in-clarification":        classRetryable,
	"internal-error":              classRetryable,
	"dependency-unavailable":      classRetryable,
}

// problem is the tolerant view of an application/problem+json body.
type problem struct {
	Type   string `json:"type"`
	Code   string `json:"code"`
	Detail string `json:"detail"`
	Reason string `json:"reason"`
	// raw is the quoted (sanitized, bounded) body when it is not a problem.
	raw string
}

// decodeProblem never fails: a body that is not JSON (an HTML gateway page)
// yields a problem with only raw set.
func decodeProblem(body []byte) problem {
	var p problem
	if err := json.Unmarshal(body, &p); err != nil {
		return problem{raw: bounded(strings.TrimSpace(string(body)), maxErrorBody)}
	}
	p.Code = bounded(strings.TrimSpace(p.Code), 128)
	p.Reason = bounded(strings.TrimSpace(p.Reason), 128)
	p.Detail = bounded(p.Detail, maxErrorBody)
	return p
}

// slug is the last path segment of the problem `type` URI.
func (p problem) slug() string {
	t := p.Type
	if i := strings.IndexAny(t, "#?"); i >= 0 {
		t = t[:i]
	}
	t = strings.TrimRight(t, "/")
	if i := strings.LastIndexAny(t, "/:"); i >= 0 {
		t = t[i+1:]
	}
	return bounded(t, 128)
}

// code is the stable fleet code, falling back to the type URI slug.
func (p problem) code() string {
	if p.Code != "" {
		return p.Code
	}
	return p.slug()
}

// text is the detail quoted on an error: the problem detail, else the raw body.
func (p problem) text() string {
	if p.Detail != "" {
		return p.Detail
	}
	return p.raw
}

// unavailable wraps ErrTransportUnavailable with a sanitized cause.
func unavailable(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ports.ErrTransportUnavailable, sanitizeLog(fmt.Sprintf(format, args...)))
}

// unavailableCause is unavailable that keeps the cause in the error chain
// (%w), so errors.Is(err, context.Canceled) still matches (the breaker
// excludes the caller giving up). The text stays sanitized.
func unavailableCause(cause error, format string, args ...any) error {
	return fmt.Errorf("%w: %s: %w", ports.ErrTransportUnavailable, sanitizeLog(fmt.Sprintf(format, args...)), cause)
}

// errRacingCancel marks a cancel answered 404 transport-request-not-found:
// the cancel overtook the request. Transient for the dispatcher (it wraps
// ports.ErrTransportUnavailable), but the dependency answered, so the
// breaker does not count it.
var errRacingCancel = errors.New("cancel raced ahead of the request")

// transientStatus reports the statuses that are never an answer.
func transientStatus(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusTooEarly ||
		status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
}

// classify resolves the replay class of a problem code the contract knows;
// an unknown code falls to the status in the callers and is passed through
// typed, never collapsed into a transient retry.
func classify(p problem) (replayClass, bool) {
	if c, ok := replayClasses[p.code()]; ok {
		return c, true
	}
	return 0, false
}

// createError maps a non-2xx answer of POST /transport-requests.
func createError(status int, body []byte) error {
	p := decodeProblem(body)
	class, known := classify(p)
	if known && class == classRetryable || !known && transientStatus(status) {
		return unavailable("status %d %s", status, p.code())
	}
	if known && class == classOutcome || !known && status == http.StatusUnprocessableEntity {
		return ports.TransportRefusedOutcomeError{Reason: outcomeReason(p), Detail: p.text()}
	}
	return finalError(status, p)
}

// cancelError maps a non-2xx answer of POST .../cancellation.
func cancelError(status int, body []byte) error {
	p := decodeProblem(body)
	code := p.code()
	if status == http.StatusConflict && (code == "transport-not-cancellable" || code == "transport-ended") {
		return ports.CancelRefusedError{Code: code, Detail: p.text()}
	}
	if status == http.StatusNotFound && code == "transport-request-not-found" {
		return fmt.Errorf("%w: status %d %s: %w", ports.ErrTransportUnavailable, status, sanitizeLog(code), errRacingCancel)
	}
	return createError(status, body)
}

// outcomeReason is the 422 `reason` field, else the code in reason spelling.
func outcomeReason(p problem) string {
	if p.Reason != "" {
		return p.Reason
	}
	return strings.ToUpper(strings.ReplaceAll(p.code(), "-", "_"))
}

// finalError is the FINAL refusal; a status with no code is named http-<n>.
func finalError(status int, p problem) error {
	code := p.code()
	if code == "" {
		code = fmt.Sprintf("http-%d", status)
	}
	return ports.TransportRefusedFinalError{Code: code, Detail: p.text()}
}
