package materialflow

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

func body(code string, extra string) []byte {
	return []byte(fmt.Sprintf(`{"type":"https://example.test/problems/%s","title":"t","status":0,"code":%q%s}`, code, code, extra))
}

type want int

const (
	wantFinal want = iota
	wantOutcome
	wantUnavailable
)

func classOf(t *testing.T, err error) (want, string) {
	t.Helper()
	var fin ports.TransportRefusedFinalError
	var out ports.TransportRefusedOutcomeError
	switch {
	case errors.As(err, &fin):
		return wantFinal, fin.Code
	case errors.As(err, &out):
		return wantOutcome, out.Reason
	case errors.Is(err, ports.ErrTransportUnavailable):
		return wantUnavailable, ""
	}
	t.Fatalf("error %v is none of final/outcome/unavailable", err)
	return 0, ""
}

// Every status/code of the create route maps to its replay class (D7).
func TestCreateErrorMapsEveryCodeToItsReplayClass(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   []byte
		class  want
		detail string
	}{
		{"bad-request", 400, body("bad-request", ""), wantFinal, "bad-request"},
		{"invalid-parameter", 400, body("invalid-parameter", ""), wantFinal, "invalid-parameter"},
		{"key required", 400, body("idempotency-key-required", ""), wantFinal, "idempotency-key-required"},
		{"key invalid", 400, body("idempotency-key-invalid", ""), wantFinal, "idempotency-key-invalid"},
		{"conflict", 409, body("transport-request-conflict", ""), wantFinal, "transport-request-conflict"},
		{"key reused", 409, body("idempotency-key-reused", ""), wantFinal, "idempotency-key-reused"},
		{"expired", 410, body("transport-request-expired", ""), wantFinal, "transport-request-expired"},
		{"unknown container", 422, body("unknown-container", `,"reason":"UNKNOWN_CONTAINER","transport_request_id":"x"`), wantOutcome, "UNKNOWN_CONTAINER"},
		{"busy", 422, body("container-busy", `,"reason":"CONTAINER_BUSY"`), wantOutcome, "CONTAINER_BUSY"},
		{"unreachable", 422, body("destination-unreachable", `,"reason":"DESTINATION_UNREACHABLE"`), wantOutcome, "DESTINATION_UNREACHABLE"},
		{"subsystem", 422, body("subsystem-unavailable", `,"reason":"SUBSYSTEM_UNAVAILABLE"`), wantOutcome, "SUBSYSTEM_UNAVAILABLE"},
		{"reason from body, not code", 422, body("container-busy", `,"reason":"UNKNOWN_CONTAINER"`), wantOutcome, "UNKNOWN_CONTAINER"},
		{"reason absent: derived from code", 422, body("container-busy", ""), wantOutcome, "CONTAINER_BUSY"},
		{"internal-error", 500, body("internal-error", ""), wantUnavailable, ""},
		{"dependency-unavailable", 503, body("dependency-unavailable", ""), wantUnavailable, ""},
		{"503 status body", 503, []byte(`{"status":"not_ready"}`), wantUnavailable, ""},
		{"408", 408, nil, wantUnavailable, ""},
		{"425", 425, nil, wantUnavailable, ""},
		{"429", 429, nil, wantUnavailable, ""},
		{"502 html", 502, []byte("<html>bad gateway</html>"), wantUnavailable, ""},
		{"504", 504, nil, wantUnavailable, ""},
		{"code missing: slug from type", 409, []byte(`{"type":"https://x/problems/transport-request-conflict","status":409}`), wantFinal, "transport-request-conflict"},
		{"slug with trailing slash and fragment", 410, []byte(`{"type":"urn:p:transport-request-expired/#x"}`), wantFinal, "transport-request-expired"},
		{"422 slug only", 422, []byte(`{"type":"https://x/problems/container-busy","reason":"CONTAINER_BUSY"}`), wantOutcome, "CONTAINER_BUSY"},
		{"unknown code 400 passes through typed", 400, body("brand-new-code", ""), wantFinal, "brand-new-code"},
		{"unknown code 409 passes through typed", 409, body("brand-new-code", ""), wantFinal, "brand-new-code"},
		{"unknown 4xx without body is final by status", 403, nil, wantFinal, "http-403"},
		{"unknown 422 reason passes through", 422, body("brand-new-code", `,"reason":"NEW_REASON"`), wantOutcome, "NEW_REASON"},
		{"3xx is never success", 302, nil, wantFinal, "http-302"},
		{"known RETRYABLE code under 4xx stays transient", 404, body("transport-request-not-found", ""), wantUnavailable, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			class, detail := classOf(t, createError(tc.status, tc.body))
			if class != tc.class || detail != tc.detail {
				t.Fatalf("status %d: class %d detail %q, want class %d detail %q", tc.status, class, detail, tc.class, tc.detail)
			}
		})
	}
}

// Cancellation: 404 not-found is RETRYABLE (cancel can race ahead of the
// request) and must never be an answer, or the cancel is lost; the two 409
// RETRYABLE codes are answers (CancelRefused).
func TestCancelErrorSplitsAnswersFromFailures(t *testing.T) {
	notFound := cancelError(404, body("transport-request-not-found", ""))
	if class, _ := classOf(t, notFound); class != wantUnavailable {
		t.Fatalf("404 transport-request-not-found must be transient, got %v", notFound)
	}
	for _, code := range []string{"transport-not-cancellable", "transport-ended"} {
		err := cancelError(409, body(code, ""))
		var refused ports.CancelRefusedError
		if !errors.As(err, &refused) || refused.Code != code {
			t.Fatalf("409 %s must be CancelRefused{%s}, got %v", code, code, err)
		}
		if !errors.Is(err, ports.ErrTransportRefusedFinal) {
			t.Fatalf("CancelRefused must close the dispatcher row (errors.Is final), got %v", err)
		}
	}
	for status, code := range map[int]string{400: "idempotency-key-invalid", 409: "idempotency-key-reused", 410: "transport-request-expired"} {
		if class, got := classOf(t, cancelError(status, body(code, ""))); class != wantFinal || got != code {
			t.Fatalf("cancel %d %s: class %d code %q", status, code, class, got)
		}
	}
	for _, status := range []int{408, 425, 429, 500, 502, 503} {
		if class, _ := classOf(t, cancelError(status, nil)); class != wantUnavailable {
			t.Fatalf("cancel %d must be transient", status)
		}
	}
}

// CodeQL go/log-injection: the dispatcher logs these errors; a hostile
// detail must carry no line break and stay bounded.
func TestProblemDetailIsSanitizedAndBounded(t *testing.T) {
	evil := "x\r\nINFO forged=1" + strings.Repeat("y", 2000)
	err := createError(400, body("bad-request", fmt.Sprintf(`,"detail":%q`, evil)))
	var fin ports.TransportRefusedFinalError
	if !errors.As(err, &fin) {
		t.Fatalf("want final, got %v", err)
	}
	for _, s := range []string{fin.Detail, err.Error()} {
		if strings.ContainsAny(s, "\r\n") {
			t.Fatalf("line break survives in %q", s)
		}
	}
	if len(fin.Detail) > 512 {
		t.Fatalf("detail %d bytes, want <= 512", len(fin.Detail))
	}
	// the code is attacker-controlled too
	err = createError(400, []byte("{\"code\":\"a\\r\\nb\"}"))
	if strings.ContainsAny(err.Error(), "\r\n") {
		t.Fatalf("line break in code survives: %q", err.Error())
	}
	// a non-problem body is quoted sanitized and bounded
	err = createError(403, []byte("nope\r\n"+strings.Repeat("z", 2000)))
	errors.As(err, &fin)
	if strings.ContainsAny(fin.Detail, "\r\n") || len(fin.Detail) > 512 {
		t.Fatalf("raw body detail not sanitized/bounded: %q", fin.Detail)
	}
}
