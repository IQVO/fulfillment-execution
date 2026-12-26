// Command sweep is the entrypoint of the three sweep CronJobs (expire-leases,
// sweep-cpt-misses, equipment-waits; ADR-0003, ADR-0025, ADR-0037, ADR-0079). It POSTs the sweep
// endpoint of this release's own Service with a per-attempt timeout and a
// bounded, backed-off retry, exits non-zero when it gives up, and asks the
// Istio sidecar to quit on EVERY exit path, so an unavailable or rolling API
// fails the Job fast instead of hanging it until activeDeadlineSeconds
// (ADR 0048).
//
// Configuration (all from the environment, rendered by the chart):
//
//	SWEEP_URL              endpoint to POST (required)
//	SWEEP_REQUEST_TIMEOUT  per-attempt timeout, Go duration (default 15s)
//	SWEEP_MAX_ATTEMPTS     attempts before giving up (default 4)
//	SWEEP_RETRY_BACKOFF    first backoff, doubled per attempt (default 1s)
//	SWEEP_MAX_BACKOFF      backoff cap (default 8s)
//	SIDECAR_QUIT_URL       Istio quit endpoint (default
//	                       http://127.0.0.1:15020/quitquitquit; empty disables)
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/claudioed/fulfillment-execution/internal/observability"
)

func main() {
	logger := newLogger(os.Getenv("LOG_LEVEL"))
	slog.SetDefault(logger)

	serviceName := os.Getenv("OTEL_SERVICE_NAME")
	if serviceName == "" {
		serviceName = "fulfillment-execution-sweep"
	}
	shutdown, err := observability.Setup(context.Background(), serviceName, observability.ServiceVersion(), observability.Endpoint())
	if err != nil {
		logger.Warn("opentelemetry setup degraded", "error", errdesc.Safe(err))
	}
	flush := func() {
		if shutdown == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
		defer cancel()
		if err := shutdown(ctx); err != nil {
			logger.Warn("opentelemetry shutdown failed", "error", errdesc.Safe(err))
		}
	}

	r := runner{client: newClient(), logger: logger, sleep: sleepCtx, flush: flush}
	os.Exit(r.runMain(context.Background(), os.LookupEnv))
}

// flushTimeout bounds the final export; it sits inside the Job's deadline.
const flushTimeout = 3 * time.Second

// newClient traces the sweep POST and propagates its context to the API. The
// sidecar quit is not traced: it happens after the telemetry flush.
func newClient() *http.Client {
	return &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport,
		otelhttp.WithFilter(func(r *http.Request) bool { return r.URL.Path != "/quitquitquit" }))}
}

// newLogger is the JSON logger with trace ids, honouring LOG_LEVEL.
func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	}
	return slog.New(observability.NewSlogHandler(
		slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl})))
}
