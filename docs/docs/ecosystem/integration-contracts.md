---
id: integration-contracts
title: Integration contracts
sidebar_label: Integration contracts
sidebar_position: 2
description: The exact topics, envelopes, mappings, idempotency guarantees and configuration behind this service's live Kafka edges.
---

# Integration contracts

The operational detail behind the Kafka and HTTP edges on the
[Context map](./context-map.md). Everything here is taken from the adapter
code on `develop` and from the consumers' own code, not from intent.

## Topic summary

| Direction | Topic | Event | Adapter | Consumer group |
| --- | --- | --- | --- | --- |
| Consume | `warehouse.work-planning.events` | `WorkReleased` | `internal/adapters/inbound/kafka/consumer.go` | `WORK_RELEASED_CONSUMER_GROUP` (default `fulfillment-execution`); a new group starts at the **latest** offset |
| Consume (opt-in) | `warehouse.product-master.events` | `ProductClassified` | `internal/adapters/inbound/kafka/product_classified_consumer.go`, only when `PRODUCT_CLASSIFICATION_MODE=kafka` | `PRODUCT_CLASSIFICATION_CONSUMER_GROUP` (no default; required) |
| Consume (opt-in) | `warehouse.material-flow-control.events` | `TransportAccepted`, `TransportRejected`, `ContainerArrivedAtStation`, `TransportCompleted`, `TransportFailed` (only these five) | `internal/adapters/inbound/kafka/material_flow_consumer.go` | `MATERIAL_FLOW_CONTROL_CONSUMER_GROUP` (default `fulfillment-execution.material-flow-control-events`), only with `MATERIAL_FLOW_CONTROL_MODE=http`; DLQ `warehouse.material-flow-control.events.dlq` |
| Consume (opt-in) | `warehouse.task-interleaving.events` | `InterleavingHintIssued` | `internal/adapters/inbound/kafka/interleaving_hint_consumer.go`, only when `TASK_INTERLEAVING_MODE=kafka` | `TASK_INTERLEAVING_CONSUMER_GROUP` (no default; required) |
| Consume (opt-in) | `warehouse.facility.events` | `AisleAccessProfileDeclared`, `LocationSlotRegistered`, `LocationSlotHandlingUnitDeclared`, `LocationSlotDecommissioned` (only these four) | `internal/adapters/inbound/kafka/facility_layout_consumer.go`, only while `EQUIPMENT_REQUIREMENTS` is `shadow` or `on` | `FACILITY_LAYOUT_CONSUMER_GROUP` (no default in the binary; required then); a new group starts at the **earliest** offset |
| Consume (opt-in) | `warehouse.equipment-management.events` | `EquipmentSignedOn`, `EquipmentSignedOff`, `EquipmentAvailabilityChanged` (only these three) | `internal/adapters/inbound/kafka/equipment_consumer.go`, only while `EQUIPMENT_REQUIREMENTS` is `shadow` or `on` | `EQUIPMENT_CONSUMER_GROUP` (no default in the binary; required then); a new group starts at the **earliest** offset |
| Consume (opt-in) | `warehouse.process-path-management.events` | process-path catalogue events | `internal/adapters/outbound/kafkacatalog`, only when `PATH_CATALOGUE_SOURCE=kafka` | a fresh group per process: full replay on every boot |
| Publish | `warehouse.fulfillment.events` | `TaskAvailable`, `TaskClaimed`, `TaskCompleted`, `TaskCPTMissed`, `PackageManifested`, `PackageDiverted`, `WeightDiscrepancyDetected` ([ADR-0053](../adr/0053-promote-package-exception-facts-to-integration-topic.md)), `TransferPicked`, `TransferDispatched`, `TransferArrived`, `TaskLeaseReleased` ([ADR-0076](../adr/0076-a-lease-is-released-when-the-equipment-it-needs-goes-away.md), only with `EQUIPMENT_REQUIREMENTS=on`), `TaskWaitingForEquipment` ([ADR-0079](../adr/0079-a-task-waiting-for-equipment-nobody-holds-is-reported-once-by-a-sweep.md), only with `EQUIPMENT_REQUIREMENTS=on`), `PickShortReported` ([ADR-0080](../adr/0080-a-picker-reports-a-short-pick.md), no consumer yet) | `internal/adapters/outbound/kafka/publisher.go` | – |
| Publish | `warehouse.work-planning.events.dlq` | failed / poison `WorkReleased` | `consumer.go` (`DeadLetterTopic`), only when `EVENT_PUBLISHER=kafka` | – |
| Publish + consume | `warehouse.fulfillment.analytics` | `TaskCreated`, `TaskClaimed`, `LeaseExpired`, `TaskCompleted`, `ItemPicked`, `PackageSealed`, `WeightDiscrepancyDetected`, `LabelApplied`, `PackageDiverted`, `PackageManifested`, `TaskLeaseReleased`, `TaskWaitingForEquipment` ([ADR-0012](../adr/0012-analytical-data-product.md)) | `outbound/kafka/analytics_publisher.go` → `inbound/kafka/analytics_consumer.go` (projector) | `fulfillment-analytics` (constant) |

The projector applies five of the twelve analytics types (`TaskClaimed`,
`TaskCompleted`, `LeaseExpired`, `WeightDiscrepancyDetected`,
`PackageManifested`) and ignores the rest.

## Who depends on this service

Found by searching the sibling repositories' `develop` branches for this
service's topics, CloudEvents types, base URL and MCP endpoint. No other
repository consumes `warehouse.fulfillment.analytics`.

| Consumer | Edge | What it uses | Where (in that repo) |
| --- | --- | --- | --- |
| wes-work-planning | Kafka `warehouse.fulfillment.events` | `TaskCompleted` (`work_unit_id`) to record completion of the work unit | `internal/adapters/inbound/kafka/consumer.go`, `usecases/apply_task_completed.go` |
| labor-performance | Kafka `warehouse.fulfillment.events`, group `KAFKA_CONSUMER_GROUP` (default `labor-performance`) | `TaskCompleted` (`associate_id`, `duration_seconds`, `task_type`) | `internal/adapters/inbound/kafka/consumer.go`, `cmd/labor/main.go` |
| inventory-storage | Kafka `warehouse.fulfillment.events`, group `inventory-storage-confirm-pick` | `TaskCompleted` of PICK tasks, counted per order to confirm picked reservations; `TaskCompleted` of RELOCATE tasks (`sku`, `from_bin`, `to_bin`, `quantity`, `relocation_ref`) applied as a RelocateStock (its ADR 0039); `TaskCompleted` of REPLENISH tasks (`sku`, `from_bin`, `to_bin`, `quantity`, `request_ref`) applied as a RelocateStock with reason REPLENISHMENT (its ADR 0041) | `internal/adapters/inbound/kafka/task_completed_consumer.go` |
| order-management | Kafka `warehouse.fulfillment.events`, group `order-management-repromise` | `TaskCPTMissed` and `PackageManifested` (re-promise loop) | `internal/adapters/inbound/kafka/repromise_consumer.go` |
| exception-management *(planned — repo not built yet)* | Kafka `warehouse.fulfillment.events` | `PackageDiverted` and `WeightDiscrepancyDetected` (opens its problem-solve case on the divert; [ADR-0053](../adr/0053-promote-package-exception-facts-to-integration-topic.md)) | *(no checkout to cite yet)* |
| network-inventory-planning | Kafka `warehouse.fulfillment.events` | `TransferPicked`, `TransferDispatched`, `TransferArrived` (transfer saga) | `internal/adapters/inbound/kafka/transfer_fact_consumer.go` |
| workforce-management | REST `GET /capacity/{capability}` behind a circuit breaker, base URL `FULFILLMENT_EXECUTION_BASE_URL`, `INSTALLED_CAPACITY_MODE` | installed station count when committing a shift plan | `internal/adapters/outbound/fulfillmentexecution/client.go`, `cmd/workforce/main.go` |
| warehouse-ops-agent | MCP (`FULFILLMENT_EXECUTION_MCP_ENDPOINT`) and REST (`FULFILLMENT_EXECUTION_REST_URL`, `FULFILLMENT_EXECUTION_REPORTS_REST_URL`) | the [MCP tools](../mcp/tools.md) and the REST API | `internal/config/config.go` |
| warehouse-console | REST through Kong at `/api/fulfillment-execution` | the throughput report on its context-reports screen | `src/config.ts`, `src/features/context-reports/fulfillmentExecution.config.tsx` |
| e2e-tests | Kafka and REST | end-to-end scenarios | `e2e_test.go`, `transfer_test.go` |

`GET /capacity/{capability}` matches the registered capability string
exactly, so `GET /capacity/PICK` returns `0` when stations registered `pick`.

```mermaid
sequenceDiagram
    participant WP as wes-work-planning
    participant K1 as warehouse.work-planning.events
    participant FE as fulfillment-execution
    participant K2 as warehouse.fulfillment.events
    participant C as labor-performance, inventory-storage,<br/>order-management, network-inventory-planning
    WP->>K1: WorkReleased (key = work unit)
    K1->>FE: consume (group fulfillment-execution)
    FE->>FE: ApplyWorkReleased: dedupe, catalogue lookup,<br/>save Task + outbox row in one tx
    Note over FE: station claim-next / complete over REST or MCP
    FE->>K2: TaskCompleted (+ TransferPicked etc.) via outbox relay
    K2->>WP: TaskCompleted (work_unit_id)
    K2->>C: TaskCompleted / TaskCPTMissed / PackageManifested / Transfer*
```

Source: `internal/adapters/inbound/kafka/consumer.go`,
`internal/application/usecases/consume_work_released.go`,
`internal/adapters/outbound/postgres/outbox_relay.go`, and the consumer files listed
in the table above.

## Outbound HTTP

| Dependency | Call | When | Failure behaviour |
| --- | --- | --- | --- |
| facility-layout | `GET {FACILITY_LAYOUT_BASE_URL}/locations/{locationCode}` | `RegisterStation`, only with `LOCATION_ROLE_MODE=http` | Behind a circuit breaker (`internal/adapters/outbound/facilitylayout`); an error or open breaker yields "role unknown", which is accepted ([ADR-0024](../adr/0024-station-location-code-and-workcenter-role-check.md)). |
| material-flow-control | `POST {MATERIAL_FLOW_CONTROL_BASE_URL}/transport-requests` (and the cancellation route) with `Idempotency-Key` | a task whose container must be moved, only with `MATERIAL_FLOW_CONTROL_MODE=http`; called by the transport dispatcher, never inside a unit of work | Per-attempt ids (`<taskId>-attempt-<n>`); FINAL and OUTCOME refusals end the attempt, transient failures retry the same id and key until `TRANSPORT_ATTEMPT_DEADLINE`; behind a circuit breaker (`internal/adapters/outbound/materialflow`). Exhaustion publishes `TaskTransportExhausted` ([ADR-0067](../adr/0067-fulfillment-execution-requests-container-transports-from-material-flow-control.md)). |
| fulfillment-reports (own service) | `GET {REPORTS_BASE_URL}/reports/throughput` | MCP report tools, only with `REPORTS_BASE_URL` | The tool returns an error result. |

## Inbound: `ProductClassified`

Only with `PRODUCT_CLASSIFICATION_MODE=kafka`
([ADR-0039](../adr/0039-product-classification-local-copy.md)). The consumer
dispatches on the full type
`com.warehouse.wms.product-master.product.ProductClassified` (key and
`subject` = the SKU) and ignores every other type on the topic. Each event is
a full-state replacement of one SKU's classification (`sku`,
`handling_tags`, `temperature_class`, `dot_hazard_class`,
`classification_source`, `version`) and is upserted into
`product_classification_copy` with a version guard, so an older event never
overwrites a newer one. `SealPackage` reads the hazard class from that copy
for the segregation check. A payload that breaks the contract (missing
`sku`, `version < 1`, `dot_hazard_class` outside 1–9) is logged and
committed past; any other failure retries the same message with backoff
(200ms to 5s) until it succeeds, so it blocks its partition but never loses
an event.

## Inbound: `InterleavingHintIssued`

Only with `TASK_INTERLEAVING_MODE=kafka`
([ADR-0051](../adr/0051-interleaving-hints-advise-claimnext.md)). The consumer
dispatches on the full type
`com.warehouse.wes.task-interleaving.stationtrip.InterleavingHintIssued` (key
and `subject` = the station id) and ignores every other type on the topic.
Each event is an **advisory** hint (`hint_id`, `station_id`, `site_id`,
`expires_at`, ranked `candidates`) and replaces the station's single ACTIVE
row of `interleaving_hints` — a newer hint supersedes the previous one.
`ClaimNext` reads the station's active, unexpired hint only as a tie-break
inside one priority band (same task type, same CPT instant): the hinted
candidates still in the pool are tried first, lowest rank before higher, and
the CPT ordering across bands is never crossed. Every failure mode fails
open — no hint, an expired hint, no hinted candidate in the pool, or a failed
hint read all behave exactly as without a hint. A payload that breaks the
contract (missing `hint_id`/`station_id`/`site_id`/`expires_at`, empty
`candidates`, rank < 1, a blank candidate `task_id`) is logged and committed
past; any other failure retries the same message with backoff (200ms to 5s)
until it succeeds.

## Inbound: facility-layout's aisle profile and slot unit

Only while `EQUIPMENT_REQUIREMENTS` is `shadow` or `on`
([ADR-0073](../adr/0073-facility-layout-facts-are-copied-locally-to-derive-equipment-needs.md)); `off`
starts no consumer. The consumer reads `warehouse.facility.events` under `FACILITY_LAYOUT_CONSUMER_GROUP`
and dispatches on the full type, applying exactly four and ignoring the rest of facility-layout's
Published Language. `com.warehouse.wms.facility-layout.aisle.AisleAccessProfileDeclared` (key and
`subject` = the aisle id) replaces the aisle's row of `aisle_access_copy` with the full state it carries
(`accessClass`, `levelAccess`) and deletes the row when it carries neither.
`com.warehouse.wms.facility-layout.locationslot.LocationSlotHandlingUnitDeclared` and
`LocationSlotRegistered` (only when it carries the optional `handlingUnit`) set the slot's row of
`slot_handling_unit_copy`; `LocationSlotDecommissioned` deletes it. An occurrence older than the one the
copy already holds for its aisle or slot is ignored, never an error. A payload that breaks the pinned
contract is logged and committed past; any other failure retries the same message with backoff (200ms
to 5s) until it succeeds. The copy is read when a task is created to derive the equipment the task needs
([ADR-0072](../adr/0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md)).

## Inbound: equipment-management's sessions and unit status

Only while `EQUIPMENT_REQUIREMENTS` is `shadow` or `on`
([ADR-0074](../adr/0074-equipment-sessions-and-unit-status-are-copied-locally-to-grant-station-capabilities.md));
`off` starts no consumer. The consumer reads `warehouse.equipment-management.events` under
`EQUIPMENT_CONSUMER_GROUP` and dispatches on the full type, applying exactly three of the six types the
producer publishes. `com.warehouse.wms.equipment-management.session.EquipmentSignedOn` (key and `subject` =
the unit id) stores an open session of `equipment_session_copy` (keyed by `session_id`, with the
capability snapshot, the station and the opaque associate) and the unit status it carries;
`...session.EquipmentSignedOff` ends the session, whatever the reason; `...equipmentunit.EquipmentAvailabilityChanged`
stores the unit status. The unit status of `equipment_unit_copy` is replaced only by an equal or higher
`version` (the events of one command share their version); a session is never reopened by a late
sign-on. A grant is stored exactly as published and is the string a task derives as a need
(`access:LIFT_HIGH`, `hu:pallet`, `equip:reach-truck`); the producer's spec pins no pattern, so the decoder
validates the grammar (access: one upper-case class; hu: and equip: lower case) and skips a message with a
grant outside it. A payload that breaks the pinned contract is logged and committed past; any other
failure retries the same message with backoff (200ms to 5s) until it succeeds. The copy is read at claim
time through `ports.EquipmentGrants`
([ADR-0072](../adr/0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md)).

Every message on every one of these topics is a **CloudEvents 1.0** event in
structured content mode, built and validated with the official
`sdk-go/v2/event` package via `internal/adapters/kafka/cloudevents`, and every
produced message carries `content-type: application/cloudevents+json;
charset=UTF-8` ([ADR-0032](../adr/0032-cloudevents-mandatory-envelope.md)).
There is no flat envelope and no envelope toggle.

Client library on both sides: `github.com/segmentio/kafka-go` (pure Go, no
cgo). Broker list comes from `KAFKA_BROKERS`, default `localhost:9092`.

A shared broker for the whole platform runs in the `warehouse-infra` kind
cluster, exposed on the host at `localhost:9092`. This repo's own
`docker-compose.yml` deliberately defines **only Postgres** — adding a second
broker would fragment the platform's integration testing.

## Inbound: `WorkReleased`

### Envelope

A CloudEvents 1.0 event; this consumer dispatches on the full `type`
`com.warehouse.wes.work-planning.workunit.WorkReleased` and ignores any other
type:

```json
{
  "specversion": "1.0",
  "id": "11111111-1111-4111-8111-111111111111",
  "source": "/warehouse/wes-work-planning",
  "type": "com.warehouse.wes.work-planning.workunit.WorkReleased",
  "subject": "wu-8a1f",
  "time": "2026-08-21T22:00:00Z",
  "datacontenttype": "application/json",
  "dataschema": "urn:warehouse:wes-work-planning:events:WorkReleased:v1",
  "data": {
    "path_id": "pick-zone-a",
    "work_unit_id": "wu-8a1f",
    "cpt": "2026-08-23T18:00:00Z",
    "ref": "order-4471",
    "fragile": false,
    "gift_wrap": false
  }
}
```

`fragile` and `gift_wrap` are optional packing hints (default `false`).
`line_no` is the optional 1-based order line the release is for
([ADR-0041](../adr/0041-task-completed-carries-line-no.md)); when it is absent
the task's line stays unknown and is never guessed from the work unit id.

### The translation (Anti-Corruption Layer)

| From | To | How |
| --- | --- | --- |
| `data.path_id` | `task.Type` | process-path catalogue lookup, longest `matchPrefix` wins — see below |
| `data.work_unit_id` | `shared.OrderRef` | direct |
| `data.cpt` | `shared.CPT` | RFC 3339 timestamp |
| *(from the matched path)* | `shared.CapabilitySet` | the path definition's `requiredCapabilities` |
| `data.fragile` / `data.gift_wrap` | `Task.Fragile` / `Task.GiftWrap` | direct, default `false` |
| `data.line_no` | `Task.SourceLineNo` | direct; republished as `line_no` on `TaskCompleted` |
| `data.ref` | — | decoded; becomes `demand_id` on a transfer fact |
| `data.relocation` | `Task.Relocation` (`task.RelocationMove`) | RELOCATE path only, validated by `task.NewRelocationMove`; see below |
| `data.replenishment` | `Task.Replenishment` (`task.ReplenishmentMove`) | REPLENISH path only, validated by `task.NewReplenishmentMove`; see below |

The consumer then calls the **existing** `CreateTask` use case. No new use
case was introduced for the Kafka path — creating a task from released work
*is* what `CreateTask` is for, and giving the Kafka path its own parallel use
case would have meant two code paths that must stay in agreement.

:::info[path_id resolves through the process-path catalogue]
Since [ADR-0017](../adr/0017-process-path-catalogue-as-configuration.md) the consumer calls `PathCatalogue.Lookup(path_id)`:
the **longest** declared `matchPrefix` that prefixes the id (case-insensitive)
wins, and the matched definition supplies both the task type (its `id`, e.g.
`PICK`, `PACK`, `SLAM`, `REBIN`) and the required capabilities. A `path_id`
that matches nothing is a **hard error** — the message is not acked as a
silent Pick task, which is what the retired prefix-guessing code used to do.

The catalogue comes from `PATH_CATALOGUE_SOURCE`: `file` (default) loads
`PATH_CATALOGUE_FILE` once at boot; `kafka` replays
`warehouse.process-path-management.events` into memory and follows live
changes. The `warehouse-infra` k3s cluster runs the `kafka` source; its
`config/process-paths/sortable-fc.yaml` is kept only as the rollback target
and as a handy file for local `go run`.
:::

### Idempotency

Kafka is at-least-once, so redelivery is expected, not exceptional. Before
creating anything, the consumer calls:

```go
isNew, err := c.Processed.MarkProcessed(ctx, env.EventId) // the CloudEvents id
if !isNew {
    return nil   // already applied by a prior delivery — ack anyway
}
```

`MarkProcessed` returns `true` **only** if this call newly recorded the id, so
the check-and-record is a single atomic operation rather than a
read-then-write race.

| Adapter | Mechanism |
| --- | --- |
| Postgres | `processed_events (event_id TEXT PRIMARY KEY, processed_at TIMESTAMPTZ)` — the column now stores the CloudEvents `id`; the primary-key constraint *is* the deduplication |
| Memory | mutex-guarded `map[string]struct{}` |

A unit test feeds the same `id` twice and asserts exactly one task exists.

### Failure handling

A message that fails handling after the in-process retries (ADR-0029: 3
attempts with jittered backoff) is published to
`warehouse.work-planning.events.dlq` with `x-dlq-*` failure headers, and the
loop continues. A message that is not a valid CloudEvents 1.0 event —
including the retired flat `event_id`/`event_type` envelope — is a
deterministic poison message: it is dead-lettered immediately, never retried
and never parsed any other way. The DLQ writer is wired only when
`EVENT_PUBLISHER=kafka`; otherwise the failure is only logged. Since
ADR-0036 the processed-event claim, the catalogue lookup and the task
creation commit in ONE UnitOfWork (`usecases.ApplyWorkReleased`), so a
failed create leaves no `processed_events` row — a replayed dead-lettered
message simply re-applies, no manual clearing needed. Only a message that
genuinely completed keeps its row.

Consumer group: `WORK_RELEASED_CONSUMER_GROUP`, default `fulfillment-execution`.

WorkReleased may carry an optional inter-warehouse-transfer correlation
block (`transfer_ref`, `work_kind`, `site_id`, `sku`, `quantity`); see
[ADR-0036](../adr/0036-transfer-task-types-and-facts.md). Its presence
turns the created task into transfer work whose completion publishes a
transfer fact; absence is exactly the pre-ADR-0036 behavior.

### RELOCATE work: `data.relocation`

Work released on the `RELOCATE` process path is one move of an approved
slot plan (slotting-optimization ADR 0010, planned by wes-work-planning). It
carries one nested object; the full contract is in
[ADR-0047](../adr/0047-relocate-tasks-execute-slot-plan-moves.md):

```json
"data": {
  "path_id": "RELOCATE",
  "work_unit_id": "slot-plan-7-move-3",
  "cpt": "2026-09-30T23:00:00Z",
  "ref": "plan-7",
  "relocation": {"plan_id": "plan-7", "move_seq": 3, "kind": "Assign", "sku": "SKU-1", "to_bin": "WH1-FWD-A01-01-01-A"}
}
```

| field | rule |
| --- | --- |
| `plan_id` | required, non-blank (`SlotPlanApproved.data.plan_id`) |
| `move_seq` | required integer `>= 0`: the move's position in `SlotPlanApproved.data.moves` |
| `kind` | required, exactly `Relocate`, `Assign` or `Vacate` |
| `sku` | required, non-blank |
| `from_bin` | required for `Relocate` and `Vacate`; omitted for an `Assign` (scanned at completion) |
| `to_bin` | required for `Relocate` and `Assign`; omitted for a `Vacate` (scanned at completion) |

A RELOCATE release without the object, the object on another path, or an
object that is not a valid move is dead-lettered and creates no task. RELOCATE
work keeps no source order or line (`order_ref` / `line_no` are never
published for it).

### REPLENISH work: `data.replenishment`

Work released on the `REPLENISH` process path is one pick-face replenishment
request (pick-face-replenishment, planned by wes-work-planning). It carries one
nested object next to `relocation`; the full contract is in
[ADR-0050](../adr/0050-replenish-tasks-execute-pick-face-replenishment.md):

```json
"data": {
  "path_id": "REPLENISH",
  "work_unit_id": "replenish-req-9",
  "cpt": "2026-09-30T16:00:00Z",
  "ref": "req-9",
  "replenishment": {"request_id": "req-9", "sku": "SKU-1", "from_bin": "WH1-RSV-AMB-B02-03-02-C",
                    "to_bin": "WH1-FWD-AMB-A01-01-01-A", "quantity": 24, "priority": "URGENT"}
}
```

| field | rule |
| --- | --- |
| `request_id` | required, non-blank, at most 200 characters |
| `sku` | required, non-blank |
| `from_bin`, `to_bin` | required, non-blank, different |
| `quantity` | required integer `>= 1` (an absent value is rejected) |
| `priority` | required, exactly `NORMAL` or `URGENT` |

A REPLENISH release without the object, the object on another path (the
RELOCATE path included), a `relocation` object on the REPLENISH path, or an object
that is not a valid move is dead-lettered and creates no task.

## Outbound: transfer facts (`TransferPicked` / `TransferDispatched` / `TransferArrived`)

When a task carrying a transfer correlation block completes, exactly ONE
fact is selected by `work_kind` and published on
`warehouse.fulfillment.events` alongside the unchanged `TaskCompleted`,
committing with the task's Completed state in the same outbox transaction:

| `work_kind` | fact |
| --- | --- |
| `TRANSFER_PICK` | `TransferPicked` |
| `TRANSFER_DISPATCH` | `TransferDispatched` |
| `TRANSFER_ARRIVAL` | `TransferArrived` |

Envelope: type `com.warehouse.wes.fulfillment-execution.transfer.<Fact>`,
dataschema `urn:warehouse:fulfillment-execution:events:<Fact>:v1`,
subject and Kafka key = the completing task id, `time` = the completion
time. Payload: `{transfer_ref, demand_id?, work_unit_id, task_id,
work_kind, site_id?, sku?, quantity?}` — `demand_id` is the release's own
`ref`. Non-transfer tasks never publish a transfer fact.

## Outbound: `TaskCompleted`

### Selection

The publisher is chosen at the composition root:

```go
if getenv("EVENT_PUBLISHER", "log") != "kafka" {
    return events.NewLogPublisher(logger), nil, func() {}
}
// with Postgres: encoders feed the transactional outbox (ADR-0020)
integration := outboundkafka.NewPublisherWithWriter(nil, tasks, stations, uuid.NewString)
analytics := outboundkafka.NewAnalyticsPublisherWithWriter(nil, tasks, uuid.NewString)
return postgres.NewOutboxPublisher(pool, integration, analytics), relay, ...
```

Both satisfy `ports.EventPublisher`, so **no use case knows which one it
got** — the default stays `log` so tests and local runs need no broker.

### Envelope on the wire

```json
{
  "specversion": "1.0",
  "id": "6f1c2a3b-4d5e-4f60-8a7b-9c0d1e2f3a4b",
  "source": "/warehouse/fulfillment-execution",
  "type": "com.warehouse.wes.fulfillment-execution.task.TaskCompleted",
  "subject": "task-8a1f",
  "time": "2026-08-22T14:04:00Z",
  "datacontenttype": "application/json",
  "dataschema": "urn:warehouse:fulfillment-execution:events:TaskCompleted:v1",
  "data": {
    "task_id": "task-8a1f",
    "station_id": "station-03",
    "work_unit_id": "wu-8a1f",
    "associate_id": "worker-42",
    "duration_seconds": 245,
    "task_type": "PICK",
    "order_ref": "order-4471",
    "line_no": 2,
    "site_id": "WH1"
  }
}
```

`site_id` is the optional site the work was done at
([ADR-0070](../adr/0070-task-completed-carries-site-id.md)): the order site,
else the placement site, else the transfer site; omitted when unknown.

`associate_id`, `duration_seconds`, `task_type`, `order_ref`, `line_no` and
`site_id` are omitted when empty (`omitempty` on `TaskCompletedData`); `order_ref` and
`line_no` were added by [ADR-0040](../adr/0040-task-completed-carries-order-ref.md)
and [ADR-0041](../adr/0041-task-completed-carries-line-no.md) so
inventory-storage can confirm the reservation of one order line.

A RELOCATE task's `TaskCompleted` carries the executed move in five more
fields ([ADR-0047](../adr/0047-relocate-tasks-execute-slot-plan-moves.md)).
They are present only when `task_type` is `RELOCATE` and omitted on every
other task:

```json
"data": {
  "task_id": "task-rel-1", "station_id": "station-07", "work_unit_id": "slot-plan-7-move-3",
  "duration_seconds": 90, "task_type": "RELOCATE",
  "sku": "SKU-1", "from_bin": "FWD-A", "to_bin": "RSV-2", "quantity": 12, "relocation_ref": "plan-7:3"
}
```

`from_bin` / `to_bin` are the planned bins, or the bin the operator scanned on
the side the move left open. `quantity` is the operator-confirmed count.
`relocation_ref` is `<plan_id>:<move_seq>`. The names and JSON types are
pinned by a golden test and by a round trip through inventory-storage's own
struct shape (`internal/adapters/outbound/kafka/relocation_wire_test.go`).

A REPLENISH task's `TaskCompleted` carries `sku`, `from_bin`, `to_bin` and
`quantity` as above plus the additive `request_ref`, the replenishment request
id ([ADR-0050](../adr/0050-replenish-tasks-execute-pick-face-replenishment.md));
`relocation_ref`, `order_ref` and `line_no` are absent, and `request_ref` is
omitted on every other task:

```json
"data": {
  "task_id": "task-rep-1", "station_id": "station-07", "work_unit_id": "replenish-req-9",
  "duration_seconds": 90, "task_type": "REPLENISH",
  "sku": "SKU-1", "from_bin": "WH1-RSV-AMB-B02-03-02-C", "to_bin": "WH1-FWD-AMB-A01-01-01-A",
  "quantity": 20, "request_ref": "req-9"
}
```

`quantity` is the operator-confirmed count (it may be below the planned
quantity). inventory-storage applies it as a RelocateStock with reason
`REPLENISHMENT` and `source_ref` = `request_ref` (its ADR 0041). The names and
types are pinned by a golden test and by a decode through a field-for-field copy
of inventory-storage's decoder and required-field rules
(`internal/adapters/outbound/kafka/replenishment_wire_test.go`).

Message key (and CloudEvents `subject`): the task id, so all events for one
task land on the same partition and preserve order. The `id` is a UUID v4
minted once at encode time and stored in the outbox row, so a relay retry
republishes the same `id`.

### The enrichment

`TaskCompleted` as a domain event carries only `TaskId` and `StationId`. The
publisher backfills the third field:

```go
t, err := p.Tasks.FindById(ctx, tc.TaskId)
workUnitId = string(t.OrderRef())
```

`OrderRef` was populated from `WorkReleased.data.work_unit_id` when the task
was created, so the value returned is exactly the one Work Planning sent —
it can call `RecordCompletion(workUnitId)` without a join.

The enrichment happens **in the adapter**, never on the domain event. The
correlation key exists because a specific consumer needs it; letting that
requirement shape the domain model would be the tail wagging the dog. The same
repo-lookup pattern is used by `inventory-storage`'s publisher for
`ReservationRevoked`, so it is a platform convention.

`TaskCPTMissed` and `PackageManifested` (ADR-0025) are published the same
way, keyed by task id and package id respectively. Any other event passed to
this publisher is **skipped**, not errored — it is not part of the published
integration contract.

## Configuration

| Env var | Default | Effect |
| --- | --- | --- |
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated broker list for the consumers, the publishers and the outbox relay |
| `EVENT_PUBLISHER` | `log` | `kafka` swaps in the Kafka encoders (via the outbox when Postgres is set) for `ports.EventPublisher`, and wires the `WorkReleased` DLQ writer |
| `WORK_RELEASED_CONSUMER_GROUP` | `fulfillment-execution` | Consumer group of the `WorkReleased` consumer |
| `OUTBOX_RELAY_INTERVAL` | `1s` | Idle poll interval of the outbox relay |
| `PATH_CATALOGUE_SOURCE` | `file` | `kafka` makes this service a consumer of `warehouse.process-path-management.events` |
| `DATABASE_URL` | *(unset)* | Unset selects in-memory repositories **including** `ProcessedEvents` — idempotency then holds only for the lifetime of the process |

That last row matters operationally: running with `EVENT_PUBLISHER=kafka` but
without `DATABASE_URL` gives you in-memory deduplication, so a restart forgets
which events were processed and redelivered messages will create duplicate
tasks. The consumer starts regardless of storage choice.

## Verifying it end to end

With the shared broker running:

```bash
# 1. Inbound — publish a WorkReleased, confirm a Task appears
kafka-console-producer.sh --broker-list localhost:9092 \
  --topic warehouse.work-planning.events <<'EOF'
{"specversion":"1.0","id":"11111111-1111-4111-8111-111111111111","source":"/warehouse/wes-work-planning","type":"com.warehouse.wes.work-planning.workunit.WorkReleased","subject":"wu-8a1f","time":"2026-08-23T09:00:00Z","datacontenttype":"application/json","dataschema":"urn:warehouse:wes-work-planning:events:WorkReleased:v1","data":{"path_id":"pick-zone-a","work_unit_id":"wu-8a1f","cpt":"2026-08-23T18:00:00Z","ref":"order-4471"}}
EOF
curl -sS localhost:8080/queues/PICK/depth      # depth increments by exactly 1

# 2. Send the identical CloudEvent (same id) again — depth must NOT change

# 3. Outbound — with EVENT_PUBLISHER=kafka, drive the flow over HTTP
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic warehouse.fulfillment.events --from-beginning
# then register a station, claim-next, complete — and watch the message land
# with work_unit_id == "wu-8a1f"
```

## Contract linting

Both `apis/openapi.yaml` and `apis/asyncapi.yaml` are linted by
[Spectral](https://stoplight.io/open-source/spectral) in the `api-lint` CI
job, using `.spectral.yaml` and `.spectral.asyncapi.yaml`. A contract change
that breaks either ruleset fails the build before it can reach a consumer.

Spectral validates the spec's internal consistency; the code's conformance
to the CloudEvents wire format is pinned by the golden exact-JSON tests in
`internal/adapters/outbound/kafka/golden_test.go` (one per published `type`)
and by the testcontainers Kafka integration tests. See the
[Events](../api-reference/events.md) page for the full catalogue.
