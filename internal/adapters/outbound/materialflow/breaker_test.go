package materialflow_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/materialflow"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

type stateLog struct{ states []int64 }

func (s *stateLog) SetState(dependency string, state int64) { s.states = append(s.states, state) }

func counting(status int, body string) (*httptest.Server, *atomic.Int32) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	return srv, &hits
}

// Five consecutive dependency failures open the breaker: the sixth call is
// refused locally (no server hit) as ErrTransportUnavailable, for both
// methods (one breaker per dependency).
func TestBreakerOpensOnConsecutiveFailuresAndShortCircuits(t *testing.T) {
	srv, hits := counting(503, `{"code":"dependency-unavailable"}`)
	defer srv.Close()
	rec := &stateLog{}
	b := materialflow.NewBreakerClientWithTimeout(materialflow.NewClient(srv.URL, nil), rec, time.Hour)
	for i := 0; i < 5; i++ {
		if _, err := b.RequestTransport(context.Background(), request()); !errors.Is(err, ports.ErrTransportUnavailable) {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	before := hits.Load()
	_, err := b.RequestTransport(context.Background(), request())
	if !errors.Is(err, ports.ErrTransportUnavailable) || hits.Load() != before {
		t.Fatalf("open breaker: err %v, hits %d -> %d (want no hit)", err, before, hits.Load())
	}
	if err := b.CancelTransport(context.Background(), "r", "k"); !errors.Is(err, ports.ErrTransportUnavailable) || hits.Load() != before {
		t.Fatalf("cancel through the open breaker: err %v hits %d", err, hits.Load())
	}
	if len(rec.states) == 0 || rec.states[len(rec.states)-1] != 2 {
		t.Fatalf("recorded states %v, want the last to be open (2)", rec.states)
	}
}

// A business answer (FINAL/OUTCOME refusal, cancel answer) is the dependency
// working: it never trips the breaker.
func TestBreakerIgnoresRefusalsAndPassesTheTypedErrorThrough(t *testing.T) {
	srv, hits := counting(422, `{"code":"unknown-container","reason":"UNKNOWN_CONTAINER"}`)
	defer srv.Close()
	b := materialflow.NewBreakerClientWithTimeout(materialflow.NewClient(srv.URL, nil), nil, time.Hour)
	for i := 0; i < 8; i++ {
		_, err := b.RequestTransport(context.Background(), request())
		var out ports.TransportRefusedOutcomeError
		if !errors.As(err, &out) || out.Reason != "UNKNOWN_CONTAINER" {
			t.Fatalf("call %d: %#v", i, err)
		}
	}
	if hits.Load() != 8 {
		t.Fatalf("server hit %d times, want 8 (breaker must stay closed)", hits.Load())
	}
	conflict, chits := counting(409, `{"code":"transport-ended"}`)
	defer conflict.Close()
	cb := materialflow.NewBreakerClientWithTimeout(materialflow.NewClient(conflict.URL, nil), nil, time.Hour)
	for i := 0; i < 8; i++ {
		var refused ports.CancelRefusedError
		if err := cb.CancelTransport(context.Background(), "r", "k"); !errors.As(err, &refused) {
			t.Fatalf("cancel %d: %#v", i, err)
		}
	}
	if chits.Load() != 8 {
		t.Fatalf("cancel answers tripped the breaker: %d hits", chits.Load())
	}
}

// No in-call retry: the dispatcher owns the same-key retry schedule, so one
// failing call is exactly one HTTP request.
func TestBreakerDoesNotRetryInsideACall(t *testing.T) {
	srv, hits := counting(500, `{"code":"internal-error"}`)
	defer srv.Close()
	b := materialflow.NewBreakerClient(materialflow.NewClient(srv.URL, nil), nil)
	_, _ = b.RequestTransport(context.Background(), request())
	if hits.Load() != 1 {
		t.Fatalf("hits %d, want 1", hits.Load())
	}
}

func TestBreakerPassesTheAcceptedAnswerThrough(t *testing.T) {
	srv, _ := counting(202, `{"transport_order_id":"ORD-3"}`)
	defer srv.Close()
	ans, err := materialflow.NewBreakerClient(materialflow.NewClient(srv.URL, nil), nil).RequestTransport(context.Background(), request())
	if err != nil || ans.OrderID != "ORD-3" {
		t.Fatalf("%+v %v", ans, err)
	}
}

// A caller giving up (context.Canceled) is not the dependency failing: six
// cancelled calls leave the breaker closed (M1).
func TestBreakerIgnoresCancelledCalls(t *testing.T) {
	srv, hits := counting(202, `{"transport_order_id":"o-1"}`)
	defer srv.Close()
	b := materialflow.NewBreakerClientWithTimeout(materialflow.NewClient(srv.URL, nil), nil, time.Hour)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for i := 0; i < 6; i++ {
		if _, err := b.RequestTransport(cancelled, request()); !errors.Is(err, ports.ErrTransportUnavailable) || !errors.Is(err, context.Canceled) {
			t.Fatalf("call %d: %v (want unavailable wrapping context.Canceled)", i, err)
		}
	}
	if _, err := b.RequestTransport(context.Background(), request()); err != nil {
		t.Fatalf("healthy call after six cancelled ones: %v (breaker opened)", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("server hit %d times, want 1", hits.Load())
	}
}

// A cancel answered 404 transport-request-not-found is the documented race
// (the cancel overtook the request): transient for the dispatcher, but the
// dependency answered, so it never counts against the breaker (M2).
func TestBreakerIgnoresRacingCancel404(t *testing.T) {
	srv, hits := counting(404, `{"code":"transport-request-not-found"}`)
	defer srv.Close()
	b := materialflow.NewBreakerClientWithTimeout(materialflow.NewClient(srv.URL, nil), nil, time.Hour)
	for i := 0; i < 6; i++ {
		if err := b.CancelTransport(context.Background(), "r", "k"); !errors.Is(err, ports.ErrTransportUnavailable) {
			t.Fatalf("cancel %d: %v (want still transient)", i, err)
		}
	}
	if hits.Load() != 6 {
		t.Fatalf("server hit %d times, want 6 (breaker must stay closed)", hits.Load())
	}
}
