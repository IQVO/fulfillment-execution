package httpobs_test

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/fulfillment-execution/internal/adapters/httpobs"
	"github.com/claudioed/fulfillment-execution/internal/observability"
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

func TestUse_ProbesAreSilentAndRequestsAreTraced(t *testing.T) {
	rec := recordSpans(t)
	var logs bytes.Buffer
	r := chi.NewRouter()
	httpobs.Use(r, "svc", slog.New(observability.NewSlogHandler(slog.NewJSONHandler(&logs, nil))))
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	r.Get("/healthz", ok)
	r.Get("/readyz", ok)
	r.Get("/tasks/{id}", ok)

	for _, path := range []string{"/healthz", "/readyz"} {
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	if len(rec.Ended()) != 0 || logs.Len() != 0 {
		t.Fatalf("probes produced %d spans and logs %q", len(rec.Ended()), logs.String())
	}

	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/tasks/t1?q=secret", nil))
	spans := rec.Ended()
	if len(spans) != 1 || spans[0].Name() != "GET /tasks/{id}" {
		t.Fatalf("spans = %v, want one GET /tasks/{id}", spans)
	}
	line := logs.String()
	if !strings.Contains(line, spans[0].SpanContext().TraceID().String()) || strings.Contains(line, "secret") {
		t.Fatalf("log line must carry the trace id and no query string: %s", line)
	}
}

func TestUse_PanicBecomes500(t *testing.T) {
	r := chi.NewRouter()
	httpobs.Use(r, "svc", nil)
	r.Get("/boom", func(http.ResponseWriter, *http.Request) { panic("boom") })
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/boom", nil))
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", w.Code)
	}
}
