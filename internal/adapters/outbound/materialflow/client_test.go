package materialflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/materialflow"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

var dueBy = time.Date(2026, 12, 4, 15, 0, 0, 0, time.UTC)

func request() ports.TransportRequest {
	return ports.TransportRequest{
		RequestID: "task-1-attempt-2", ContainerID: "TOTE-9", Source: "WH1-AUTO-ASRS-A-00-00-S", Destination: "FWD1",
		Purpose: ports.TransportPurposeReplenish, Priority: ports.TransportPriorityUrgent, DueBy: dueBy, IdempotencyKey: "key-task-1-attempt-2",
	}
}

type recorded struct {
	method, path, rawPath, key, ctype, accept, traceparent string
	body                                                   []byte
}

func serve(t *testing.T, status int, ctype, answer string, hdr map[string]string) (*httptest.Server, *recorded) {
	t.Helper()
	rec := &recorded{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.method, rec.path, rec.rawPath = r.Method, r.URL.Path, r.URL.EscapedPath()
		rec.key, rec.ctype, rec.accept = r.Header.Get("Idempotency-Key"), r.Header.Get("Content-Type"), r.Header.Get("Accept")
		rec.traceparent = r.Header.Get("Traceparent")
		rec.body, _ = io.ReadAll(r.Body)
		for k, v := range hdr {
			w.Header().Set(k, v)
		}
		if ctype != "" {
			w.Header().Set("Content-Type", ctype)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, answer)
	}))
	t.Cleanup(srv.Close)
	return srv, rec
}

func TestRequestTransportPostsTheContractBody(t *testing.T) {
	srv, rec := serve(t, 202, "application/json", `{"transport_request_id":"task-1-attempt-2","transport_order_id":"ORD-7","status":"IN_PROGRESS"}`, nil)
	ans, err := materialflow.NewClient(srv.URL+"/", nil).RequestTransport(context.Background(), request())
	if err != nil || ans.OrderID != "ORD-7" {
		t.Fatalf("answer %+v err %v, want ORD-7", ans, err)
	}
	if rec.method != "POST" || rec.path != "/transport-requests" || rec.key != "key-task-1-attempt-2" ||
		rec.ctype != "application/json" || rec.accept != "application/json" {
		t.Fatalf("request line/headers = %+v", rec)
	}
	var got map[string]any
	if err := json.Unmarshal(rec.body, &got); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	want := map[string]any{
		"transport_request_id": "task-1-attempt-2", "container_id": "TOTE-9", "source": "WH1-AUTO-ASRS-A-00-00-S",
		"destination": "FWD1", "purpose": "REPLENISH", "priority": "URGENT", "due_by": "2026-12-04T15:00:00Z",
	}
	if len(got) != len(want) {
		t.Fatalf("body fields %v, want exactly %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("body[%s] = %v, want %v", k, got[k], v)
		}
	}
}

func TestRequestTransportPropagatesTraceparent(t *testing.T) {
	prev := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(prev) })
	tp := sdktrace.NewTracerProvider()
	ctx, span := tp.Tracer("t").Start(context.Background(), "dispatch")
	defer span.End()
	srv, rec := serve(t, 202, "application/json", `{"transport_order_id":"O"}`, nil)
	if _, err := materialflow.NewClient(srv.URL, nil).RequestTransport(ctx, request()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rec.traceparent, span.SpanContext().TraceID().String()) {
		t.Fatalf("traceparent %q does not carry trace %s", rec.traceparent, span.SpanContext().TraceID())
	}
}

func TestRequestTransportAcceptedShapes(t *testing.T) {
	// a replayed answer is the same answer; any 2xx with an order id is success
	for name, tc := range map[string]struct {
		status int
		hdr    map[string]string
	}{
		"replayed 202": {202, map[string]string{"Idempotency-Replayed": "true", "Location": "/transport-requests/x"}},
		"200":          {200, nil},
	} {
		t.Run(name, func(t *testing.T) {
			srv, _ := serve(t, tc.status, "application/json", `{"transport_order_id":"ORD-1"}`, tc.hdr)
			ans, err := materialflow.NewClient(srv.URL, nil).RequestTransport(context.Background(), request())
			if err != nil || ans.OrderID != "ORD-1" {
				t.Fatalf("answer %+v err %v", ans, err)
			}
		})
	}
}

// An id-less 2xx is never a silent success: the dispatcher would record an
// acceptance with no order. It is transient (same id, same key).
func TestRequestTransportIdLess2xxIsUnavailable(t *testing.T) {
	for name, answer := range map[string]string{
		"missing":   `{"transport_request_id":"task-1-attempt-2"}`,
		"empty":     `{"transport_order_id":""}`,
		"blank":     `{"transport_order_id":"  "}`,
		"not json":  `<html>ok</html>`,
		"no body":   ``,
		"wrong typ": `{"transport_order_id":7}`,
	} {
		t.Run(name, func(t *testing.T) {
			srv, _ := serve(t, 202, "application/json", answer, nil)
			ans, err := materialflow.NewClient(srv.URL, nil).RequestTransport(context.Background(), request())
			if !errors.Is(err, ports.ErrTransportUnavailable) || ans.OrderID != "" {
				t.Fatalf("answer %+v err %v, want ErrTransportUnavailable", ans, err)
			}
		})
	}
}

// A 3xx on POST is followed as a GET by net/http unless the client refuses:
// the second handler must never be hit and the call must be an error.
func TestRequestTransportNeverFollowsARedirect(t *testing.T) {
	var hits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"transport_order_id":"ORD-FROM-REDIRECT"}`)
	}))
	defer target.Close()
	for _, status := range []int{301, 302, 303, 307, 308} {
		srv, _ := serve(t, status, "", "", map[string]string{"Location": target.URL + "/elsewhere"})
		ans, err := materialflow.NewClient(srv.URL, nil).RequestTransport(context.Background(), request())
		if err == nil || ans.OrderID != "" {
			t.Fatalf("%d: answer %+v err %v, want an error", status, ans, err)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("the redirect target was hit %d times", hits.Load())
	}
}

func TestRequestTransportRefusalsFollowTheReplayClasses(t *testing.T) {
	problem := func(code string, extra string) string {
		return `{"type":"https://mfc/problems/` + code + `","title":"t","code":"` + code + `"` + extra + `}`
	}
	for name, tc := range map[string]struct {
		status int
		body   string
		check  func(error) bool
	}{
		"FINAL 400": {400, problem("invalid-parameter", ""), func(e error) bool {
			var f ports.TransportRefusedFinalError
			return errors.As(e, &f) && f.Code == "invalid-parameter" && errors.Is(e, ports.ErrTransportRefusedFinal)
		}},
		"FINAL 409": {409, problem("transport-request-conflict", ""), func(e error) bool { return errors.Is(e, ports.ErrTransportRefusedFinal) }},
		"FINAL 410": {410, problem("transport-request-expired", ""), func(e error) bool {
			var f ports.TransportRefusedFinalError
			return errors.As(e, &f) && f.Code == "transport-request-expired"
		}},
		"OUTCOME 422": {422, problem("unknown-container", `,"reason":"UNKNOWN_CONTAINER","transport_request_id":"task-1-attempt-2"`), func(e error) bool {
			var o ports.TransportRefusedOutcomeError
			return errors.As(e, &o) && o.Reason == "UNKNOWN_CONTAINER" && errors.Is(e, ports.ErrTransportRefusedOutcome)
		}},
		"RETRYABLE 500":    {500, problem("internal-error", ""), func(e error) bool { return errors.Is(e, ports.ErrTransportUnavailable) }},
		"RETRYABLE 503":    {503, problem("dependency-unavailable", ""), func(e error) bool { return errors.Is(e, ports.ErrTransportUnavailable) }},
		"408":              {408, "", func(e error) bool { return errors.Is(e, ports.ErrTransportUnavailable) }},
		"425":              {425, "", func(e error) bool { return errors.Is(e, ports.ErrTransportUnavailable) }},
		"429":              {429, "", func(e error) bool { return errors.Is(e, ports.ErrTransportUnavailable) }},
		"502 gateway html": {502, "<html>", func(e error) bool { return errors.Is(e, ports.ErrTransportUnavailable) }},
		"unknown code final": {400, problem("never-seen", ""), func(e error) bool {
			var f ports.TransportRefusedFinalError
			return errors.As(e, &f) && f.Code == "never-seen"
		}},
		"slug fallback": {409, `{"type":"https://mfc/problems/transport-request-conflict"}`, func(e error) bool {
			var f ports.TransportRefusedFinalError
			return errors.As(e, &f) && f.Code == "transport-request-conflict"
		}},
	} {
		t.Run(name, func(t *testing.T) {
			srv, _ := serve(t, tc.status, "application/problem+json", tc.body, nil)
			ans, err := materialflow.NewClient(srv.URL, nil).RequestTransport(context.Background(), request())
			if ans.OrderID != "" || err == nil || !tc.check(err) {
				t.Fatalf("answer %+v err %#v", ans, err)
			}
		})
	}
}

func TestRequestTransportTransportFailuresAreUnavailable(t *testing.T) {
	srv, _ := serve(t, 202, "", "", nil)
	url := srv.URL
	srv.Close() // connection refused
	if _, err := materialflow.NewClient(url, nil).RequestTransport(context.Background(), request()); !errors.Is(err, ports.ErrTransportUnavailable) {
		t.Fatalf("refused: %v", err)
	}
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer slow.Close()
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := materialflow.NewClient(slow.URL, nil).RequestTransport(ctx, request()); !errors.Is(err, ports.ErrTransportUnavailable) {
		t.Fatalf("timeout: %v", err)
	}
}

func TestDefaultTimeoutIsFiveSeconds(t *testing.T) {
	if materialflow.DefaultTimeout != 5*time.Second {
		t.Fatalf("DefaultTimeout = %v", materialflow.DefaultTimeout)
	}
}
