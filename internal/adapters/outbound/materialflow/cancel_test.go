package materialflow_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/materialflow"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

const cancelKey = "cancel-task-1-attempt-2"

func TestCancelTransportPostsAnEmptyBodyToTheEscapedCancellationPath(t *testing.T) {
	srv, rec := serve(t, 200, "application/json", `{"transport_request_id":"a/b","transport_order_id":"ORD-1","status":"FAILED","reason":"CANCELLED"}`, nil)
	if err := materialflow.NewClient(srv.URL, nil).CancelTransport(context.Background(), "task 1/attempt-2", cancelKey); err != nil {
		t.Fatalf("CancelTransport: %v", err)
	}
	if rec.method != "POST" || rec.rawPath != "/transport-requests/task%201%2Fattempt-2/cancellation" || rec.key != cancelKey {
		t.Fatalf("request = %+v", rec)
	}
	if len(rec.body) != 0 || rec.ctype != "" {
		t.Fatalf("cancel carries no body: body %q content-type %q", rec.body, rec.ctype)
	}
}

func TestCancelTransportAcceptsTheCancelRequestedAnswerAndAReplay(t *testing.T) {
	for name, hdr := range map[string]map[string]string{"202": nil, "replayed": {"Idempotency-Replayed": "true"}} {
		t.Run(name, func(t *testing.T) {
			srv, _ := serve(t, 202, "application/json", `{"transport_order_id":"ORD-1","status":"CANCEL_REQUESTED"}`, hdr)
			if err := materialflow.NewClient(srv.URL, nil).CancelTransport(context.Background(), "r", cancelKey); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// 404 transport-request-not-found is RETRYABLE: the cancel may race ahead of
// the request. An answer here would make the dispatcher close the row and the
// cancel would be lost.
func TestCancelTransportNotFoundIsTransientNotAnAnswer(t *testing.T) {
	srv, _ := serve(t, 404, "application/problem+json", `{"type":"https://m/problems/transport-request-not-found","code":"transport-request-not-found"}`, nil)
	err := materialflow.NewClient(srv.URL, nil).CancelTransport(context.Background(), "r", cancelKey)
	if !errors.Is(err, ports.ErrTransportUnavailable) || errors.Is(err, ports.ErrTransportRefusedFinal) {
		t.Fatalf("err %v, want ErrTransportUnavailable and not a refusal", err)
	}
}

func TestCancelTransportConflictsAreAnswers(t *testing.T) {
	for _, code := range []string{"transport-not-cancellable", "transport-ended"} {
		srv, _ := serve(t, 409, "application/problem+json", `{"code":"`+code+`","detail":"d"}`, nil)
		err := materialflow.NewClient(srv.URL, nil).CancelTransport(context.Background(), "r", cancelKey)
		var refused ports.CancelRefusedError
		if !errors.As(err, &refused) || refused.Code != code || !errors.Is(err, ports.ErrTransportRefusedFinal) {
			t.Fatalf("%s: err %#v", code, err)
		}
	}
	srv, _ := serve(t, 409, "application/problem+json", `{"code":"idempotency-key-reused"}`, nil)
	err := materialflow.NewClient(srv.URL, nil).CancelTransport(context.Background(), "r", cancelKey)
	var refused ports.CancelRefusedError
	var final ports.TransportRefusedFinalError
	if errors.As(err, &refused) || !errors.As(err, &final) || final.Code != "idempotency-key-reused" {
		t.Fatalf("key-reused must be a FINAL refusal, got %#v", err)
	}
}

func TestCancelTransportTransientClasses(t *testing.T) {
	for _, status := range []int{408, 425, 429, 500, 502, 503, 504} {
		srv, _ := serve(t, status, "application/problem+json", `{"code":"dependency-unavailable"}`, nil)
		if err := materialflow.NewClient(srv.URL, nil).CancelTransport(context.Background(), "r", cancelKey); !errors.Is(err, ports.ErrTransportUnavailable) {
			t.Fatalf("%d: %v", status, err)
		}
	}
	srv, _ := serve(t, 410, "application/problem+json", `{"code":"transport-request-expired"}`, nil)
	if err := materialflow.NewClient(srv.URL, nil).CancelTransport(context.Background(), "r", cancelKey); !errors.Is(err, ports.ErrTransportRefusedFinal) {
		t.Fatalf("410: %v", err)
	}
	srv.Close()
	if err := materialflow.NewClient(srv.URL, nil).CancelTransport(context.Background(), "r", cancelKey); !errors.Is(err, ports.ErrTransportUnavailable) {
		t.Fatalf("refused: %v", err)
	}
}

// A 2xx that is not the order view (no transport_order_id) is never a
// confirmed cancel: transient, retried under the same key.
func TestCancelTransportIdLess2xxIsUnavailable(t *testing.T) {
	for name, answer := range map[string]string{"no id": `{"status":"FAILED"}`, "html": `<html>`, "empty": ``} {
		t.Run(name, func(t *testing.T) {
			srv, _ := serve(t, 200, "application/json", answer, nil)
			if err := materialflow.NewClient(srv.URL, nil).CancelTransport(context.Background(), "r", cancelKey); !errors.Is(err, ports.ErrTransportUnavailable) {
				t.Fatalf("err %v", err)
			}
		})
	}
}

func TestCancelTransportNeverFollowsARedirect(t *testing.T) {
	var hits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = io.WriteString(w, `{"transport_order_id":"O"}`)
	}))
	defer target.Close()
	srv, _ := serve(t, 307, "", "", map[string]string{"Location": target.URL})
	if err := materialflow.NewClient(srv.URL, nil).CancelTransport(context.Background(), "r", cancelKey); err == nil || hits.Load() != 0 {
		t.Fatalf("err %v hits %d, want an error and no hit", err, hits.Load())
	}
}
