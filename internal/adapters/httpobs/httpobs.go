// Package httpobs is the one HTTP observability chain every server of this
// service uses: request id, server span, RED duration, request log, recoverer.
// Kubernetes probes are excluded from spans, metrics and logs.
package httpobs

import (
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/riandyrn/otelchi"
	otelchimetric "github.com/riandyrn/otelchi/metric"
)

// IsProbe reports whether r is a kubelet liveness or readiness probe.
func IsProbe(r *http.Request) bool {
	return r.URL.Path == "/healthz" || r.URL.Path == "/readyz"
}

// Use installs the chain on r. It must run before any route is registered. A
// nil logger falls back to slog.Default().
func Use(r *chi.Mux, serviceName string, logger *slog.Logger) {
	if logger == nil {
		logger = slog.Default()
	}
	r.Use(middleware.RequestID)
	r.Use(otelchi.Middleware(
		serviceName,
		otelchi.WithChiRoutes(r),
		otelchi.WithRequestMethodInSpanName(true),
		otelchi.WithFilter(func(r *http.Request) bool { return !IsProbe(r) }),
	))
	requestDuration := otelchimetric.NewServerRequestDuration(otelchimetric.NewBaseConfig(serviceName))
	r.Use(func(next http.Handler) http.Handler {
		instrumented := requestDuration(next)
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if IsProbe(req) {
				next.ServeHTTP(w, req)
				return
			}
			instrumented.ServeHTTP(w, req)
		})
	})
	r.Use(RequestLogger(logger))
	r.Use(middleware.Recoverer)
}

// RequestLogger logs one line per non-probe request: method, path, status,
// duration, size and request id; never headers, query strings or bodies. 5xx
// is logged at Error. It uses the *Context calls so a trace-aware handler adds
// trace_id/span_id.
func RequestLogger(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if IsProbe(r) {
				next.ServeHTTP(w, r)
				return
			}
			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)

			next.ServeHTTP(ww, r)

			attrs := []any{
				"method", sanitize(r.Method),
				"path", sanitize(r.URL.Path),
				"status", ww.Status(),
				"duration_ms", time.Since(start).Milliseconds(),
				"bytes", ww.BytesWritten(),
				"request_id", sanitize(middleware.GetReqID(r.Context())),
			}
			if ww.Status() >= http.StatusInternalServerError {
				logger.ErrorContext(r.Context(), "http request", attrs...)
			} else {
				logger.InfoContext(r.Context(), "http request", attrs...)
			}
		})
	}
}

// sanitize strips CR/LF from an attacker-controlled value (CWE-117).
func sanitize(s string) string {
	return strings.NewReplacer("\n", "", "\r", "").Replace(s)
}
