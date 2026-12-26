package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

// recordSpans installs an in-memory recorder and the W3C propagator, and
// leaves no-op globals behind.
func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})
	return rec
}

func TestSweep_PropagatesTraceAndFlushesBeforeSidecarQuit(t *testing.T) {
	rec := recordSpans(t)
	var order []string
	var traceparent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		order = append(order, r.URL.Path)
		if r.URL.Path == "/sweep" {
			traceparent = r.Header.Get("Traceparent")
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	r := runner{client: newClient(), logger: slog.New(slog.NewTextHandler(io.Discard, nil)), sleep: sleepCtx,
		flush: func() { order = append(order, "flush") }}
	code := r.runMain(context.Background(), env(map[string]string{
		"SWEEP_URL": srv.URL + "/sweep", "SIDECAR_QUIT_URL": srv.URL + "/quitquitquit",
	}))

	if code != exitOK || strings.Join(order, ",") != "/sweep,flush,/quitquitquit" {
		t.Fatalf("code = %d, order = %v", code, order)
	}
	spans := rec.Ended()
	if len(spans) != 2 || spans[1].Name() != "sweep.run" || spans[0].Parent().SpanID() != spans[1].SpanContext().SpanID() {
		t.Fatalf("spans = %v, want the client span under sweep.run", spans)
	}
	if !strings.Contains(traceparent, spans[0].SpanContext().SpanID().String()) {
		t.Fatalf("traceparent = %q", traceparent)
	}
}
