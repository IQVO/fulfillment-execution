---
id: configuration
title: Configuration reference
sidebar_label: Configuration
sidebar_position: 1
description: Every environment variable each of the six binaries reads (cmd/execution, cmd/mcp, cmd/a2a, cmd/fulfillment-projector, cmd/fulfillment-reports, cmd/sweep), with its default, whether it is required, what it does, and the file that reads it.
---

# Configuration reference

The repository builds six binaries from one Go module (and one container
image, see the `Dockerfile`). Each binary is configured **only** through
environment variables, read in its composition root under `cmd/` plus the
shared telemetry setup in `internal/observability/telemetry.go`. There is no
config file other than the process-path catalogue YAML.

Conventions on this page:

- **Default** is the value the binary uses when the variable is unset or
  empty. Every `getenv(key, fallback)` helper in this repo treats an empty
  string the same as unset.
- **Required** means the binary refuses to boot without it.
- The Helm chart (`charts/fulfillment-execution`) sets most of these for
  you; the last section maps chart values to variables.

## `cmd/execution` (the OLTP service)

The main deployable: REST API, the `WorkReleased`, `ProductClassified`,
`InterleavingHintIssued` and pack-level Kafka consumers, the optional process-path catalogue consumer, and the
transactional-outbox relay.

| Variable | Default | Required? | Meaning | Read in |
| --- | --- | --- | --- | --- |
| `HTTP_ADDR` | `:8080` | no | Listen address of the REST API (`/healthz`, `/readyz` and every route in `apis/openapi.yaml`). | `cmd/execution/main.go` |
| `LOG_LEVEL` | `info` | no | `debug`, `info`, `warn`/`warning`, `error` (case-insensitive). Anything else means `info`. Logs are JSON on stdout. | `cmd/execution/main.go` |
| `DATABASE_URL` | *(none)* | **yes** | Postgres DSN of the OLTP database. Unset is a boot error naming the variable ([ADR-0052](../adr/0052-postgres-and-kafka-are-the-only-runtime.md)): there are no in-memory adapters in the binary. The binary runs the migrations, opens a pgxpool (`MaxConns` 10, `statement_timeout` 5s) and pings it. | `cmd/execution/config.go` |
| `MIGRATIONS_DATABASE_URL` | value of `DATABASE_URL` | no | Direct (non-PgBouncer, session-mode) DSN used **only** for the golang-migrate step at boot. The runtime pool always uses `DATABASE_URL`. See [ADR-0031](../adr/0031-migrations-direct-postgres-connection.md). | `cmd/execution/main.go` |
| `KAFKA_BROKERS` | *(none)* | **yes** | Comma-separated broker list; unset is a boot error naming the variable (no `localhost:9092` default). Used by the three consumers, the publishers, the outbox relay, the DLQ writer, the catalogue consumer and `/readyz`. | `cmd/execution/config.go` |
| `EVENT_PUBLISHER` | `kafka` | no | `kafka` is the only accepted value (domain events go through `outbox_events` and the always-on relay; the `WorkReleased` dead-letter writer is always wired). `log` or anything else is a boot error. | `cmd/execution/main.go`, `internal/composition/publisher.go` |
| `OUTBOX_RELAY_INTERVAL` | `1s` | no | Go duration the outbox relay sleeps after a pass that found fewer than 100 rows. A malformed or non-positive value silently falls back to `1s`. | `cmd/execution/main.go` (`durationEnv`) |
| `OUTBOX_MAX_ATTEMPTS` | `20` | no | Outbox relay attempt cap ([ADR-0042](../adr/0042-outbox-relay-attempt-cap.md)): a row that has failed this many sends is excluded from the relay's claims, logged once at ERROR (`outbox_id`, `topic`, `event_type`, `key`) and left in `outbox_events` for inspection; later rows, including rows with the same key, overtake it. `0` = unlimited (a poison row then blocks the relay forever). A malformed or negative value falls back to `20` with a WARN. Re-arm a row with `UPDATE outbox_events SET attempts = 0 WHERE id = ...` (see the [runbook](./runbook.md)). Chart value `config.outboxMaxAttempts`. | `cmd/execution/main.go` (`outboxMaxAttempts`) |
| `WORK_RELEASED_CONSUMER_GROUP` | *(none)* | **yes** | Stable consumer group of the `warehouse.work-planning.events` consumer; unset is a boot error. The chart renders `fulfillment-execution` (the group the binary used before). A **brand-new** group starts at the **latest** offset (`NewConsumerWithGroup`), so events published before its first join are not read. | `cmd/execution/config.go`, `internal/adapters/inbound/kafka/consumer.go` |
| `PATH_CATALOGUE_SOURCE` | `file` | no | `kafka` replays `warehouse.process-path-management.events` into memory under a per-process consumer group. The HTTP listener starts first: `/healthz` answers at once, `/readyz` answers 503 until the replay reaches the startup watermark (60s timeout, then exit), and the `WorkReleased` consumer starts only afterwards ([ADR-0044](../adr/0044-listener-before-catalogue-replay.md)). Any other value means `file`. See [ADR-0017](../adr/0017-process-path-catalogue-as-configuration.md). | `cmd/execution/main.go` |
| `PATH_CATALOGUE_FILE` | `/etc/fulfillment-execution/process-paths.yaml` | **yes in `file` mode** | Process-path catalogue YAML. A missing or invalid file is a fatal boot error. Ignored in `kafka` mode. | `cmd/execution/main.go`, `internal/adapters/outbound/filecatalog/loader.go` |
| `PRODUCT_CLASSIFICATION_MODE` | `kafka` | no | `kafka` is the only accepted value (unset = `kafka`, case-insensitive): the local copy of product-master's `ProductClassified` events (Postgres table `product_classification_copy`) is fed and read. `permissive`, `off`, `http` and anything else **fail the boot**. See [ADR-0039](../adr/0039-product-classification-local-copy.md) and [ADR-0052](../adr/0052-postgres-and-kafka-are-the-only-runtime.md). | `cmd/execution/classification.go` |
| `PRODUCT_CLASSIFICATION_CONSUMER_GROUP` | *(none)* | **yes** | Stable consumer group for `warehouse.product-master.events`; unset is a boot error. A new group starts at the **earliest** offset so the copy sees the whole history. The chart and the k3s cluster use `fulfillment-execution-product-classification`. | `cmd/execution/classification.go` |
| `PACK_VIEW_CONSUMER_GROUP` | *(none)* | **yes** | Stable consumer group of the pack-level consumer: a **second** consumer of `warehouse.product-master.events` that feeds the local PackView (Postgres table `pack_view`) from `ProductPackLevelDeclared` / `ProductPackLevelRetired`, always on ([ADR-0054](../adr/0054-case-and-each-pick-scans-and-break-case-task.md)). Unset is the boot error `PACK_VIEW_CONSUMER_GROUP is required`; a value equal to `PRODUCT_CLASSIFICATION_CONSUMER_GROUP` is the boot error `PACK_VIEW_CONSUMER_GROUP must differ from PRODUCT_CLASSIFICATION_CONSUMER_GROUP` (a shared group would split the topic's partitions between the two consumers). A new group starts at the **earliest** offset so the PackView fills from history. Chart value `config.packViewConsumerGroup` (`fulfillment-execution-pack-view`). | `cmd/execution/packview.go` |
| `INVENTORY_STORAGE_BASE_URL` | *(none)* | **yes** | Base URL of inventory-storage's REST API. Completing a `BREAK_CASE` task calls `POST <base>/containers/{lpn}/case-breaks` (5 s timeout, `Idempotency-Key` header), so there is no degraded mode without it: unset or blank is the boot error `INVENTORY_STORAGE_BASE_URL is required` ([ADR-0054](../adr/0054-case-and-each-pick-scans-and-break-case-task.md)). Chart value `config.inventoryStorageBaseUrl` (`http://inventory-storage.warehouse-systems.svc.cluster.local:80`). | `cmd/execution/config.go`, `internal/adapters/outbound/inventorystorage/client.go` |
| `PICK_BATCH_MODE` | `off` | no | Pick-batching rollout gate ([ADR-0063](../adr/0063-work-batches-formed-at-assignment-behind-a-mode-gate.md)): `off`, `shadow` or `on`. Only `on` forms work batches; with `off` or `shadow` the work-batch routes answer `503 batch-mode-off`, no batch row is written and no `WorkBatch*` event is published. Any other value is a boot error (`PICK_BATCH_MODE: ...`). No chart value: set it through `extraEnv`. | `cmd/execution/config.go`, `cmd/execution/wire_handlers.go` |
| `CLAIM_REQUIRES_CHECKIN` | `true` | no | Check-in claim rule ([ADR-0071](../adr/0071-work-is-claimed-only-at-a-checked-in-station.md)): `true` (or unset) refuses a claim on `task-claims` and `work-batches` at a station nobody is checked in at, `409 station-not-checked-in`, before the pool is read; `false` claims at any registered station. Any other value is a boot error (`CLAIM_REQUIRES_CHECKIN: ...`). Chart value `config.claimRequiresCheckin`. | `cmd/execution/config.go`, `cmd/execution/wire_handlers.go` |
| `EQUIPMENT_REQUIREMENTS` | `off` | no | Equipment-requirements rollout gate ([ADR-0072](../adr/0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md)): `off`, `shadow` or `on`, spelled exactly (no case folding, no trimming); unset and empty are `off`. Any other value is a boot error (`EQUIPMENT_REQUIREMENTS: ...`). `off` derives, copies and enforces nothing and starts no consumer: the process behaves as before. `shadow` and `on` start the facility-layout consumer that fills the layout copy ([ADR-0073](../adr/0073-facility-layout-facts-are-copied-locally-to-derive-equipment-needs.md)) and the equipment-management consumer that fills the equipment copy ([ADR-0074](../adr/0074-equipment-sessions-and-unit-status-are-copied-locally-to-grant-station-capabilities.md)), and need `FACILITY_LAYOUT_CONSUMER_GROUP` and `EQUIPMENT_CONSUMER_GROUP`. `shadow` derives the needs of every new task from the layout copy and only counts them (`fulfillment.equipment.needs_derived` by task type and need) and logs them at DEBUG: nothing is stamped and no creation fails. `on` stamps the needs on new tasks before they are saved, so the row, `TaskAvailable.required_capabilities` and `GET /tasks` carry them, and a copy that cannot be read fails the creation so the `WorkReleased` is retried. Needs are frozen at creation. At claim, `on` matches them against the registered capabilities plus the grants of the equipment the station's current occupant signed on to (`409 equipment-required` otherwise, RETRYABLE); `shadow` answers as `off` and counts what `on` would refuse (`fulfillment.equipment.claim_would_refuse`). `on` also returns a leased task to the pool when a sign-off or a unit leaving service takes its equipment away from the station ([ADR-0076](../adr/0076-a-lease-is-released-when-the-equipment-it-needs-goes-away.md)), counted in `fulfillment.equipment.lease_releases`; `shadow` only counts `fulfillment.equipment.releases_would_apply`. Chart value `config.equipmentRequirements` (rendered always), or `extraEnv` (wins). | `cmd/execution/config_equipment.go` |
| `EQUIPMENT_REQUIREMENTS_SITES` | *(empty)* | no | Comma-separated site ids the equipment policy is limited to. Each entry is trimmed and compared case-sensitively (`wh1` never matches `WH1`); a repeated id counts once. A blank value is the empty list, which with `shadow` or `on` means **every site**; an empty entry inside a non-blank value (`WH1,,WH2`, `WH1,`) is a boot error (`EQUIPMENT_REQUIREMENTS_SITES: empty entry in ...`). Checked in every mode, so a typo fails before the flip; inert while the mode is `off`. A task whose site cannot be determined is never subject. Chart value `config.equipmentRequirementsSites` (rendered only when not empty), or `extraEnv` (wins). | `cmd/execution/config_equipment.go` |
| `FACILITY_LAYOUT_CONSUMER_GROUP` | *(none)* | only with `shadow` or `on` | Stable consumer group of the consumer of facility-layout's `warehouse.facility.events` that fills the layout copy (`aisle_access_copy`, `slot_handling_unit_copy`; [ADR-0073](../adr/0073-facility-layout-facts-are-copied-locally-to-derive-equipment-needs.md)). Required, a boot error naming it, while `EQUIPMENT_REQUIREMENTS` is `shadow` or `on`; unused (and not required) in `off`. Shared by the replicas; a brand-new group starts at the **earliest** offset so the copy receives the whole history. Chart value `config.facilityLayoutConsumerGroup` (rendered always), or `extraEnv` (wins). | `cmd/execution/layout_copy.go` |
| `EQUIPMENT_WAIT_GRACE` | `5m` | no | How long the equipment wait sweep must have seen a Pending task waiting for equipment nobody at its site holds before it publishes `TaskWaitingForEquipment` ([ADR-0079](../adr/0079-a-task-waiting-for-equipment-nobody-holds-is-reported-once-by-a-sweep.md)). A positive Go duration; read in every mode, so a typo fails the boot naming the variable; used only with `EQUIPMENT_REQUIREMENTS` `shadow` or `on`. |
| `EQUIPMENT_CONSUMER_GROUP` | *(none)* | only with `shadow` or `on` | Stable consumer group of the consumer of equipment-management's `warehouse.equipment-management.events` that fills the equipment copy (`equipment_unit_copy`, `equipment_session_copy`; [ADR-0074](../adr/0074-equipment-sessions-and-unit-status-are-copied-locally-to-grant-station-capabilities.md)), which the claim reads to add the capabilities of the equipment the person checked in at a station signed on to. Required, a boot error naming it, while `EQUIPMENT_REQUIREMENTS` is `shadow` or `on`; unused (and not required) in `off`. Shared by the replicas; a brand-new group starts at the **earliest** offset so the copy receives the whole history. Chart value `config.equipmentConsumerGroup` (rendered always), or `extraEnv` (wins). | `cmd/execution/equipment_copy.go` |
| `PICK_BATCH_MAXIMUM` | `4` | no | Maximum members of one work batch (a tuning knob, never a boot error). Unset, malformed or non-positive keeps `4`. No chart value: set it through `extraEnv`. | `cmd/execution/wire_handlers.go`, `cmd/execution/env.go` |
| `MATERIAL_FLOW_CONTROL_MODE` | `off` | no | The relationship-1 edge to material-flow-control ([ADR-0067](../adr/0067-fulfillment-execution-requests-container-transports-from-material-flow-control.md)). `off` never calls MFC and starts no consumer and no dispatcher: tasks behave as before. `http` requests container transports (a task whose container must be moved waits in `AwaitingContainer`) and applies MFC's facts. `permissive` and anything else fail the boot. Chart: `config.materialFlowControlMode`, or `extraEnv` (wins). | `cmd/execution/config_transport.go` |
| `MATERIAL_FLOW_CONTROL_BASE_URL` | *(none)* | **yes**, with `http` | MFC REST base URL; must be an http or https URL with a host, else a boot error. Chart: `config.materialFlowControlBaseUrl` (`http://material-flow-control.warehouse-systems.svc.cluster.local`). | `cmd/execution/config_transport.go` |
| `MATERIAL_FLOW_CONTROL_CONSUMER_GROUP` | `fulfillment-execution.material-flow-control-events` | no | Stable consumer group of the `warehouse.material-flow-control.events` consumer (only started with `http`; DLQ `warehouse.material-flow-control.events.dlq`). Chart: `config.materialFlowControlConsumerGroup`. | `internal/adapters/inbound/kafka/material_flow_consumer.go` |
| `MATERIAL_FLOW_CONTROL_PICK_STATION` | *(unset)* | no | Goods-to-person station id a released PICK that carries `pick.container_id` is sent to; unset means such a pick does not engage the transport path. Must be the id material-flow-control knows the station by (the RETURN leg uses it as its source). Chart: `config.materialFlowControlPickStation` (rendered only when non-empty). | `cmd/execution/config_transport.go` |
| `TRANSPORT_MAX_ATTEMPTS` | `3` | no | Attempts per transport leg, each with a new request id (`<taskId>-attempt-<n>`); an integer >= 1 or a boot error, in every mode. Chart: `config.transportMaxAttempts`. | `cmd/execution/config_transport.go` |
| `TRANSPORT_ATTEMPT_DEADLINE` | `300s` | no | Same-key retry window of one attempt for a transient failure (5xx, timeout); a positive Go duration or a boot error. Chart: `config.transportAttemptDeadline`. | `cmd/execution/config_transport.go` |
| `TRANSPORT_RETRY_BACKOFF` | `30s,2m,10m` | no | CSV of waits before attempt 2, 3...; every step a positive duration and at least `TRANSPORT_MAX_ATTEMPTS`-1 steps, else a boot error. Chart: `config.transportRetryBackoff`. | `cmd/execution/config_transport.go` |
| `TASK_INTERLEAVING_MODE` | `kafka` | no | `kafka` is the only accepted value; `permissive`, `off` and anything else fail the boot. See [ADR-0051](../adr/0051-interleaving-hints-advise-claimnext.md). | `cmd/execution/interleaving.go` |
| `TASK_INTERLEAVING_CONSUMER_GROUP` | *(none)* | **yes** | Stable consumer group for `warehouse.task-interleaving.events`; unset is a boot error. A brand-new group starts at the **latest** offset (hints are short-lived). The chart and the k3s cluster use `fulfillment-execution-interleaving`. | `cmd/execution/interleaving.go` |
| `MIGRATIONS_PATH` | `migrations` | no | golang-migrate source directory (the image ships `migrations/`). | `cmd/execution/config.go` |
| `LOCATION_ROLE_MODE` | `permissive` | no | `http` (case-insensitive) makes `POST /stations` check a `locationCode` against facility-layout's location role (must be `WorkCenter`), through a retry + circuit-breaker client. Anything else accepts every `locationCode` unchecked. See [ADR-0024](../adr/0024-station-location-code-and-workcenter-role-check.md). | `cmd/execution/main.go` |
| `FACILITY_LAYOUT_BASE_URL` | *(unset)* | only meaningful with `LOCATION_ROLE_MODE=http` | Base URL of facility-layout's REST API (`GET /locations/{locationCode}` is called on it). Not validated at boot: a wrong or empty value makes every lookup fail, and `RegisterStation` then accepts the station unchecked (fail-open). | `cmd/execution/main.go`, `internal/adapters/outbound/facilitylayout/client.go` |
| `CORS_ALLOWED_ORIGINS` | `http://localhost:5173,http://localhost:5184` | no | Comma-separated browser origins the CORS middleware allows (methods GET/POST/PUT/DELETE, headers `Content-Type`, `Authorization`, `Idempotency-Key`). The defaults are the console shell and this repo's micro-frontend dev servers. | `internal/adapters/inbound/http/router.go` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `localhost:4317` | no | OTLP/gRPC collector address for traces and metrics. A bare `host:port` is turned into `http://host:port`. An unreachable collector is not fatal: telemetry is dropped and a WARN `opentelemetry error` is logged per failed export. | `internal/observability/telemetry.go` |
| `OTEL_SERVICE_NAME` | `fulfillment-execution` | no | `service.name` resource attribute, and the server name used by the HTTP span and `http.server.request.duration` middleware. | `internal/observability/telemetry.go` |
| `SERVICE_VERSION` | `dev` | no | `service.version` resource attribute (there is no build-time version). | `internal/observability/telemetry.go` |
| `ENVIRONMENT` | `local` | no | `deployment.environment.name` resource attribute. | `internal/observability/telemetry.go` |

Not configurable, but worth knowing: migrations are read from the relative
directory `migrations` (the repo root under `go run`, `/app/migrations` in the
image); the lease is 5 minutes (`usecases.DefaultLeaseDuration`); the outbox
relay claims at most 100 rows per pass; graceful shutdown is bounded by 10s;
boot-time dials (migrations, DB ping, the catalogue broker dial) retry 5
times with waits of 1, 2, 4 and 8 s, i.e. 15 s of backoff plus the attempts'
own duration (`internal/adapters/outbound/bootretry`; the code comment said
"~31s" until gap fix D22).

## `cmd/mcp` (the MCP server)

A second deployable over the **same** OLTP database. It runs migrations too,
but never starts a Kafka consumer, never reads the process-path catalogue and
never runs the outbox relay (only `cmd/execution` drains `outbox_events`).

| Variable | Default | Required? | Meaning | Read in |
| --- | --- | --- | --- | --- |
| `MCP_ADDR` | `:8090` | no | Listen address. MCP Streamable HTTP is served at `/` and `/mcp`, plus `GET /healthz`. | `cmd/mcp/main.go` |
| `LOG_LEVEL` | `info` | no | Same levels as `cmd/execution`: `debug`, `info`, `warn`/`warning`, `error`, case-insensitive (it was case-sensitive here until gap fix D22). | `cmd/mcp/main.go` |
| `DATABASE_URL` | *(none)* | **yes** | OLTP Postgres DSN; unset is a boot error naming the variable ([ADR-0052](../adr/0052-postgres-and-kafka-are-the-only-runtime.md)). | `cmd/mcp/config.go` |
| `MIGRATIONS_DATABASE_URL` | value of `DATABASE_URL` | no | Same split as `cmd/execution` ([ADR-0031](../adr/0031-migrations-direct-postgres-connection.md)). | `cmd/mcp/config.go` |
| `EVENT_PUBLISHER` | `kafka` | no | `kafka` is the only accepted value: `complete_task` writes `outbox_events` rows in its transaction for `cmd/execution`'s relay to publish. Anything else is a boot error. | `cmd/mcp/main.go` |
| `KAFKA_BROKERS` | *(none)* | **yes** | Broker list; unset is a boot error (no `localhost:9092` default). | `cmd/mcp/config.go` |
| `REPORTS_BASE_URL` | *(unset)* | no | Base URL of `cmd/fulfillment-reports`. When set, the read-only tools `get_fulfillment_throughput_report` and `get_on_time_to_cpt` are registered; unset, they are absent from `tools/list`. | `cmd/mcp/main.go` |
| `OTEL_SERVICE_NAME` | `fulfillment-execution-mcp` | no | Resource `service.name` and the HTTP middleware's server name. | `cmd/mcp/main.go` |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `SERVICE_VERSION`, `ENVIRONMENT` | as above | no | Shared telemetry settings. | `internal/observability/telemetry.go` |

## `cmd/a2a` (the A2A agent)

A third driving adapter over the same use cases and the same OLTP database
([ADR-0059](../adr/0059-a2a-inbound-adapter.md)): the Agent Card at
`/.well-known/agent-card.json`, JSON-RPC at `/` and `/a2a`, and `GET /healthz`.
Like `cmd/mcp` it runs the migrations at boot but never starts a Kafka consumer
or the outbox relay. The chart deploys it only when `a2a.enabled=true`.

| Variable | Default | Required? | Meaning | Read in |
| --- | --- | --- | --- | --- |
| `A2A_ADDR` | `:8093` | no | Listen address. | `cmd/a2a/main.go` |
| `A2A_AGENT_URL` | *(none)* | **yes** | Absolute `http(s)` URL of this agent's JSON-RPC endpoint, advertised on the Agent Card. Unset is the boot error `A2A_AGENT_URL is required`; a relative or schemeless value is `... is not an absolute http(s) URL`. | `cmd/a2a/config.go` |
| `DATABASE_URL` | *(none)* | **yes** | OLTP Postgres DSN; unset is a boot error. | `cmd/a2a/config.go` |
| `MIGRATIONS_DATABASE_URL` | value of `DATABASE_URL` | no | Same split as `cmd/execution` ([ADR-0031](../adr/0031-migrations-direct-postgres-connection.md)). | `cmd/a2a/config.go` |
| `KAFKA_BROKERS` | *(none)* | **yes** | Broker list; unset is a boot error. | `cmd/a2a/config.go` |
| `EVENT_PUBLISHER` | `kafka` | no | `kafka` is the only accepted value (the `complete_task` skill writes `outbox_events` rows for `cmd/execution`'s relay to publish); anything else is a boot error. | `cmd/a2a/config.go` |
| `LOG_LEVEL` | `info` | no | As for `cmd/execution`. | `cmd/a2a/main.go` |
| `OTEL_SERVICE_NAME` | `fulfillment-execution-a2a` | no | Resource `service.name`. | `cmd/a2a/main.go` |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `SERVICE_VERSION`, `ENVIRONMENT` | as above | no | Shared telemetry settings. | `internal/observability/telemetry.go` |

## `cmd/fulfillment-projector` (analytics writer)

Consumes `warehouse.fulfillment.analytics` (group `fulfillment-analytics`,
earliest offset for a new group) and writes the analytical database. It is the
only writer and owns the analytics migrations
([ADR-0012](../adr/0012-analytical-data-product.md)).

| Variable | Default | Required? | Meaning | Read in |
| --- | --- | --- | --- | --- |
| `ADMIN_ADDR` | `:8091` | no | Admin listener; serves only `GET /healthz` (`{"status":"ok"}`). | `cmd/fulfillment-projector/main.go` |
| `ANALYTICS_DATABASE_URL` | *(unset)* | **yes** | Read-write DSN of the analytical database (must differ from the OLTP one). Boot fails with `ANALYTICS_DATABASE_URL is required`. Pool: `MaxConns` 5, `statement_timeout` 10s. | `cmd/fulfillment-projector/main.go` |
| `ANALYTICS_MIGRATIONS_PATH` | `migrations/analytics` | no | Directory of the analytical golang-migrate files, run at boot against `ANALYTICS_DATABASE_URL`. | `cmd/fulfillment-projector/main.go` |
| `KAFKA_BROKERS` | *(none)* | **yes** | Broker list for the analytics consumer; unset is a boot error (`KAFKA_BROKERS is required`), no `localhost:9092` default. | `cmd/fulfillment-projector/main.go` |
| `LOG_LEVEL` | `info` | no | Case-insensitive, as in `cmd/execution`. | `cmd/fulfillment-projector/main.go` |
| `OTEL_SERVICE_NAME` | `fulfillment-projector` | no | Resource `service.name`. | `cmd/fulfillment-projector/main.go` |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `SERVICE_VERSION`, `ENVIRONMENT` | as above | no | Shared telemetry settings. | `internal/observability/telemetry.go` |

## `cmd/fulfillment-reports` (analytics reader)

Serves `GET /reports/throughput` and `GET /reports/throughput/freshness` over
a read-only pool (`default_transaction_read_only=on`, `MaxConns` 5,
`statement_timeout` 15s). See [Throughput report](../analytics/throughput-report.md).

| Variable | Default | Required? | Meaning | Read in |
| --- | --- | --- | --- | --- |
| `HTTP_ADDR` | `:8092` | no | Listen address. The chart overrides it to `:8080`. | `cmd/fulfillment-reports/main.go` |
| `ANALYTICS_DATABASE_URL` | *(unset)* | **yes** | DSN of the analytical database; should be a read-only role. The chart feeds it from the secret key `ANALYTICS_READER_DATABASE_URL`. | `cmd/fulfillment-reports/main.go` |
| `LOG_LEVEL` | `info` | no | Case-insensitive. | `cmd/fulfillment-reports/main.go` |
| `OTEL_SERVICE_NAME` | `fulfillment-reports` | no | Resource `service.name`. The HTTP middleware reads the same variable but falls back to `fulfillment-execution` when it is unset, so set it explicitly outside the chart. | `cmd/fulfillment-reports/main.go`, `internal/observability/telemetry.go` |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `SERVICE_VERSION`, `ENVIRONMENT` | as above | no | Shared telemetry settings. | `internal/observability/telemetry.go` |

## `cmd/sweep` (the sweep CronJobs' entrypoint)

Runs once per CronJob schedule, POSTs one sweep endpoint and exits
([ADR-0048](../adr/0048-sweep-cronjobs-fail-fast.md)). Exit codes: `0` done,
`1` gave up or rejected, `2` bad configuration.

| Variable | Default | Required? | Meaning | Read in |
| --- | --- | --- | --- | --- |
| `SWEEP_URL` | *(unset)* | **yes** | Endpoint to POST, e.g. `http://<release>:80/task-lease-expirations`. | `cmd/sweep/sweep.go` |
| `SWEEP_REQUEST_TIMEOUT` | `15s` | no | Per-attempt bound (connect + request + response), Go duration. | `cmd/sweep/sweep.go` |
| `SWEEP_MAX_ATTEMPTS` | `4` | no | Attempts before giving up; connect errors, timeouts, 429 and 5xx are retried, other non-2xx are not. | `cmd/sweep/sweep.go` |
| `SWEEP_RETRY_BACKOFF` | `1s` | no | First backoff; doubles per attempt. | `cmd/sweep/sweep.go` |
| `SWEEP_MAX_BACKOFF` | `8s` | no | Backoff cap. | `cmd/sweep/sweep.go` |
| `SIDECAR_QUIT_URL` | `http://127.0.0.1:15020/quitquitquit` | no | Istio sidecar quit endpoint, POSTed on every exit path; empty disables it. | `cmd/sweep/sweep.go` |

## Helm values that set these variables

From `charts/fulfillment-execution/values.yaml` and the Deployment templates.
The api Deployment also mounts the chart ConfigMap (`templates/configmap.yaml`:
`HTTP_ADDR`, `EVENT_PUBLISHER`, `OUTBOX_MAX_ATTEMPTS`, `KAFKA_BROKERS`, and the
`OTEL_*`/`ENVIRONMENT` keys when `otel.enabled`) with `envFrom`; an explicit
`env` entry wins over the ConfigMap for the same key. Before gap fix D14 the
ConfigMap was rendered but mounted by nothing. The mcp, projector, reports
and frontend Deployments do not mount it.

| Helm value | Sets | On which Deployment |
| --- | --- | --- |
| `config.httpAddr` (`:8080`) | `HTTP_ADDR` | api (`cmd/execution`) |
| `config.eventPublisher` (`kafka`, the only accepted value) | `EVENT_PUBLISHER` | api, mcp (`mcp.eventPublisher` is gone) |
| `config.workReleasedConsumerGroup` (`fulfillment-execution`), `config.productClassificationConsumerGroup`, `config.taskInterleavingConsumerGroup`, `config.packViewConsumerGroup` (`fulfillment-execution-pack-view`) | `WORK_RELEASED_CONSUMER_GROUP`, `PRODUCT_CLASSIFICATION_CONSUMER_GROUP`, `TASK_INTERLEAVING_CONSUMER_GROUP`, `PACK_VIEW_CONSUMER_GROUP` (all but the first only when `extraEnv` does not name them: `extraEnv` wins, so no duplicate env entry) | api |
| `config.inventoryStorageBaseUrl` (`http://inventory-storage.warehouse-systems.svc.cluster.local:80`) | `INVENTORY_STORAGE_BASE_URL` (only when `extraEnv` does not name it) | api |
| `config.outboxMaxAttempts` (`20`) | `OUTBOX_MAX_ATTEMPTS` | api |
| `config.claimRequiresCheckin` (`true`) | `CLAIM_REQUIRES_CHECKIN`, in the api env and the ConfigMap (the env entry only when `extraEnv` does not name it: `extraEnv` wins) | api |
| `config.equipmentRequirements` (`off`), `config.equipmentRequirementsSites` (empty: not rendered), `config.facilityLayoutConsumerGroup` (`fulfillment-execution-facility-layout`), `config.equipmentConsumerGroup` (`fulfillment-execution-equipment`), `config.equipmentWaitGrace` (`300s`) | `EQUIPMENT_REQUIREMENTS` (always), `EQUIPMENT_REQUIREMENTS_SITES` (only when non-empty), `FACILITY_LAYOUT_CONSUMER_GROUP` (always), `EQUIPMENT_CONSUMER_GROUP` (always), `EQUIPMENT_WAIT_GRACE` (always), each only when `extraEnv` does not name it: `extraEnv` wins, so no duplicate env entry | api |
| `config.materialFlowControlMode` (`off`), `config.materialFlowControlBaseUrl` (`http://material-flow-control.warehouse-systems.svc.cluster.local`), `config.materialFlowControlConsumerGroup` (`fulfillment-execution.material-flow-control-events`), `config.materialFlowControlPickStation` (empty: not rendered), `config.transportMaxAttempts` (`3`), `config.transportAttemptDeadline` (`300s`), `config.transportRetryBackoff` (`30s,2m,10m`) | `MATERIAL_FLOW_CONTROL_MODE`, `MATERIAL_FLOW_CONTROL_BASE_URL`, `MATERIAL_FLOW_CONTROL_CONSUMER_GROUP`, `MATERIAL_FLOW_CONTROL_PICK_STATION`, `TRANSPORT_MAX_ATTEMPTS`, `TRANSPORT_ATTEMPT_DEADLINE`, `TRANSPORT_RETRY_BACKOFF` (each only when `extraEnv` does not name it; warehouse-infra flips the mode there) | api |
| `kafka.brokers` (`kafka:9092`, required) | `KAFKA_BROKERS` | api, mcp, projector |
| `database.url` / `database.existingSecret` + `existingSecretKey` (one is required: the render fails without it) | `DATABASE_URL` | api, mcp |
| `database.migrationsExistingSecretKey` (`MIGRATIONS_DATABASE_URL`, `optional: true`) | `MIGRATIONS_DATABASE_URL` | api, mcp |
| `otel.enabled`, `otel.endpoint`, `otel.serviceName` | `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SERVICE_NAME`, `SERVICE_VERSION` (image tag), `ENVIRONMENT` (`environment`) | api; the other three get fixed service names `fulfillment-execution-mcp`, `fulfillment-projector`, `fulfillment-reports` |
| `pathCatalogue.enabled`, `pathCatalogue.mountPath` | `PATH_CATALOGUE_FILE` (`<mountPath>/process-paths.yaml`) and the ConfigMap mount | api |
| `extraEnv` | anything else, e.g. `PRODUCT_CLASSIFICATION_MODE`, `PATH_CATALOGUE_SOURCE`, `LOCATION_ROLE_MODE`, `PICK_BATCH_MODE`, `PICK_BATCH_MAXIMUM` | api |
| `mcp.httpAddr`, `mcp.logLevel`, `mcp.eventPublisher`, `mcp.reportsBaseUrl`, `mcp.extraEnv` | `MCP_ADDR`, `LOG_LEVEL`, `EVENT_PUBLISHER`, `REPORTS_BASE_URL` (derived from the reports Service when `analytics.enabled` and the value is empty) | mcp |
| `analytics.projector.adminAddr`, `analytics.migrationsPath` | `ADMIN_ADDR`, `ANALYTICS_MIGRATIONS_PATH` | projector |
| `analytics.database.*` | `ANALYTICS_DATABASE_URL` (projector: key `ANALYTICS_DATABASE_URL`; reports: key `ANALYTICS_READER_DATABASE_URL`) | projector, reports |
| `analytics.reports.httpAddr` (`:8080`) | `HTTP_ADDR` | reports |
| `sweeps.requestTimeoutSeconds` (`15`), `sweeps.maxAttempts` (`4`), `sweeps.retryBackoffSeconds` (`1`), `sweeps.maxBackoffSeconds` (`8`), `sweeps.sidecarQuitUrl` | `SWEEP_REQUEST_TIMEOUT`, `SWEEP_MAX_ATTEMPTS`, `SWEEP_RETRY_BACKOFF`, `SWEEP_MAX_BACKOFF`, `SIDECAR_QUIT_URL` (and `SWEEP_URL` from the release Service); the render fails when the retry budget does not fit `sweeps.activeDeadlineSeconds` | sweep CronJobs (`cmd/sweep`) |

`CORS_ALLOWED_ORIGINS`, `LOG_LEVEL` (api), `OUTBOX_RELAY_INTERVAL`,
`WORK_RELEASED_CONSUMER_GROUP` and `FACILITY_LAYOUT_BASE_URL` have no
dedicated chart value: set them through `extraEnv`. In the warehouse-infra
k3s cluster, `PRODUCT_CLASSIFICATION_MODE=kafka` and
`PRODUCT_CLASSIFICATION_CONSUMER_GROUP=fulfillment-execution-product-classification`
come from `terraform/locals.tf` (`sync_edge_env`); `LOCATION_ROLE_MODE` is not
set there, so the facility-layout check runs permissive in that cluster.

## Related pages

- [Runbook](./runbook.md): deployment, migrations, topics and routine procedures.
- [Observability](./observability.md): what the telemetry variables turn on.
- [Running locally](../overview/running-locally.md): the minimal set for a laptop run.
