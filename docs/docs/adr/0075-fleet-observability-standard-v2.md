---
id: 0075-fleet-observability-standard-v2
slug: /adr/0075-fleet-observability-standard-v2
title: 75. Fleet observability standard v2
sidebar_label: "75. Observability standard v2"
description: "ADR 0075 — one HTTP observability chain with probes excluded, traced outbound clients, a producer span per published message including the outbox relay and dead letters, consumer spans on every consumer, bounded MCP and A2A span names, a traced sweep job, and decode errors that never quote the payload."
---

# 75. Fleet observability standard v2

## Status

Accepted. Decided 2026-12-25. Extends [ADR 0019](./0019-standard-metrics-convention.md).

## Context

Telemetry setup, JSON logs with trace ids, `otelpgx` and most Kafka spans were already in place. The
gaps: four copies of the HTTP chain (`/readyz` traced, MCP and A2A with no request log), untraced
outbound HTTP, no span at the outbox relay, on dead letters, in the process-path catalogue consumer
or in the sweep job, client-chosen names in spans, and decode errors that embedded the whole event
payload in logs, spans and `x-dlq-error`.

## Decision

- Every chi server installs `internal/adapters/httpobs`: request id, otelchi, RED duration, request
  log, recoverer. `/healthz` and `/readyz` produce no span, metric or log line.
- Every `http.Client` uses `otelhttp.NewTransport`.
- The relay opens one producer span per message, parented to the trace stored with the outbox row,
  and sends that span's `traceparent`. A dead letter gets its own producer span under the failed
  consume span.
- MCP traces every `tools/call`, including refused ones. MCP and A2A span names come from a fixed
  set (else `unknown`), and span status never carries argument text.
- Event data is decoded with `cloudevents.DataAs`, whose error names only kind, field and offset.
  `WorkReleased` block violations and database errors are logged and spanned as a fixed reason; the
  dead letter keeps the full cause.
- `cmd/sweep` sets up telemetry, traces one `sweep.run` span per pass and flushes before quitting the
  sidecar. It never logs response bodies.
- `internal/architecture/observability_fitness_test.go` and the chart render test guard this.

## Consequences

Downstream consumer spans are now children of the relay's publish span instead of the request span;
they stay on the same trace. A failed sweep attempt no longer logs the API's problem body; read it
from the API's trace.
