---
id: events
title: Events (AsyncAPI)
sidebar_label: Events
sidebar_position: 3
description: The mandatory CloudEvents 1.0 envelope, the type naming convention, and every event this service publishes and consumes — from the real apis/asyncapi.yaml.
---

# Events

The asynchronous contract is `apis/asyncapi.yaml` (**AsyncAPI 2.6.0**), linted
in CI by Spectral alongside the OpenAPI spec. This page is hand-authored from
that file and the adapter code; the two describe the same wire format.

## The CloudEvents envelope (mandatory)

Every Kafka message this service produces **or** consumes — on the
integration topics and on the internal analytics topic — is a
**CloudEvents 1.0** event in the Kafka protocol binding's *structured*
content mode: the whole event (context attributes plus `data`) is the JSON
message value. There is no other envelope and no envelope toggle
([ADR-0032](../adr/0032-cloudevents-mandatory-envelope.md)).

- Kafka header on every produced message:
  `content-type: application/cloudevents+json; charset=UTF-8`, alongside the
  W3C `traceparent`/`tracestate` headers.
- Kafka key: the aggregate id (task id or package id) — unchanged, with the
  `Hash` balancer, so all events for one aggregate share a partition.
- Built and validated with the official `github.com/cloudevents/sdk-go/v2/event`
  package, through the single helper `internal/adapters/kafka/cloudevents`.

### Context attributes (all required)

| Attribute | Value |
| --- | --- |
| `specversion` | `"1.0"` |
| `id` | UUID v4, minted once per occurrence and persisted with the outbox row, so a redelivery carries the same id. The consumer deduplication key. |
| `source` | `/warehouse/fulfillment-execution` |
| `type` | `com.warehouse.wes.fulfillment-execution.<entity>.<EventName>` |
| `subject` | The aggregate instance id — equal to the Kafka key |
| `time` | The domain occurred-at instant, UTC, RFC 3339 |
| `datacontenttype` | `application/json` |
| `dataschema` | `urn:warehouse:fulfillment-execution:<events\|analytics>:<EventName>:v1` |
| `data` | The event payload, snake_case keys |

### The `type` naming convention

```
com.warehouse.<subdomain>.<bounded-context>.<entity>.<EventName>
```

For this service `<subdomain>` is `wes`, `<bounded-context>` is
`fulfillment-execution`, and `<entity>` is the raising aggregate — `task` or
`package`. The same `type` names an occurrence on both the integration and the
analytics topic; `dataschema` names the payload shape. A breaking payload
change ships as a new `.v2` type with a new dataschema version, never by
mutating the old one.

### Example

```json
{
  "specversion": "1.0",
  "id": "6f1c2a3b-4d5e-4f60-8a7b-9c0d1e2f3a4b",
  "source": "/warehouse/fulfillment-execution",
  "type": "com.warehouse.wes.fulfillment-execution.task.TaskCompleted",
  "subject": "task-8a1f",
  "time": "2026-09-30T15:00:00Z",
  "datacontenttype": "application/json",
  "dataschema": "urn:warehouse:fulfillment-execution:events:TaskCompleted:v1",
  "data": {
    "task_id": "task-8a1f",
    "station_id": "station-03",
    "work_unit_id": "wu-8a1f",
    "associate_id": "worker-42",
    "duration_seconds": 245,
    "task_type": "PICK",
    "order_ref": "order-8a1f",
    "line_no": 2,
    "site_id": "WH1"
  }
}
```

`order_ref` is optional (omitted when empty) and additive — the event stays
v1 ([ADR-0040](../adr/0040-task-completed-carries-order-ref.md)). It is the
upstream **order** id (`WorkReleased.ref`, kept on the task), the key
inventory-storage uses to confirm picks; it is not `work_unit_id`, which for
order work is the per-line work unit id. The analytics-topic `TaskCompleted`
carries the same optional field.

`line_no` is likewise optional (omitted when unknown, never `0`) and additive
([ADR-0041](../adr/0041-task-completed-carries-line-no.md)): the 1-based order
line the task's work was released for, copied from the optional
`WorkReleased.line_no` and stored on the task as `source_line_no`. It is set
for order work only (never transfer work) and is never parsed from
`work_unit_id`. With `order_ref` it lets inventory-storage confirm the
reservation of exactly that line. The analytics-topic `TaskCompleted` carries
it too. The valid range is 1..2147483647 (32-bit); on the consumed
`WorkReleased` a larger value is ignored (the task's line stays unknown), not
rejected.

`site_id` is optional too (omitted when unknown, never `""`) and additive
([ADR-0070](../adr/0070-task-completed-carries-site-id.md)): the site the
completed work was done at, so warehouse-planning credits the completion to
it. The first known of the order site (below), the placement site (the pick
plan's site, or the site segment of a RELOCATE / REPLENISH bin) and the
transfer site, and only when it matches `^[A-Z0-9]+$`. It is never derived
from a task id, work unit id or bin prefix; a task that knows no site
publishes the same bytes as before. The analytics-topic `TaskCompleted` is
unchanged.

On the consumed `WorkReleased`, `site_id` of order work (no `transfer_ref`) is
the fulfillment site the order named: it is kept on the task as its order site
(`tasks.order_site_id`), the rebin PACK task inherits it from the order's PICK
tasks, and `PackageManifested` publishes it as `site_id`
([ADR-0065](../adr/0065-the-orders-site-travels-from-work-released-to-package-manifested.md)).
Like `line_no`, an absent or malformed value (anything but `^[A-Z0-9]+$`) is
ignored, not rejected: the task is created without a site. On transfer work
`site_id` stays the transfer fact's site and nothing else.

## Channels

| Channel | Direction | Content |
| --- | --- | --- |
| `warehouse.fulfillment.events` | published | Integration events (below) |
| `warehouse.fulfillment.analytics` | published, consumed by this service's own projector | Analytics events ([ADR-0012](../adr/0012-analytical-data-product.md)) |
| `warehouse.work-planning.events` | consumed | `WorkReleased` from wes-work-planning |
| `warehouse.process-path-management.events` | consumed (when `PATH_CATALOGUE_SOURCE=kafka`) | `ProcessPath*` catalogue events |
| `warehouse.product-master.events` | consumed | `ProductPackLevelDeclared` / `ProductPackLevelRetired` (always on, group `PACK_VIEW_CONSUMER_GROUP`, [ADR-0054](../adr/0054-case-and-each-pick-scans-and-break-case-task.md)) and `ProductClassified` (when `PRODUCT_CLASSIFICATION_MODE=kafka`, group `PRODUCT_CLASSIFICATION_CONSUMER_GROUP`, [ADR-0039](../adr/0039-product-classification-local-copy.md)) from product-master |
| `warehouse.task-interleaving.events` | consumed (when `TASK_INTERLEAVING_MODE=kafka`) | `InterleavingHintIssued` from task-interleaving ([ADR-0051](../adr/0051-interleaving-hints-advise-claimnext.md)) |

Server: `kafka.warehouse-systems.internal:9092`, protocol `kafka`, configured
per service via `KAFKA_BROKERS`.

## Events published — integration (`warehouse.fulfillment.events`)

| `type` | `data` fields | Consumed by |
| --- | --- | --- |
| `com.warehouse.wes.fulfillment-execution.task.TaskAvailable` | `task_id`, `task_type`, `site_id`, `from_location`, `to_location`, `required_capabilities`, `cpt`?, `priority_band`, `available_at` ([ADR-0049](../adr/0049-task-pool-events-task-available-and-task-claimed.md); a PICK with a sited plan is announced too, a pick missing site or pick face is not — [ADR-0062](../adr/0062-pick-tasks-are-announced-to-the-open-task-pool.md)) | task-interleaving |
| `com.warehouse.wes.fulfillment-execution.task.TaskClaimed` | `task_id`, `task_type`, `station_id`, `claimed_at` ([ADR-0049](../adr/0049-task-pool-events-task-available-and-task-claimed.md)) | task-interleaving |
| `com.warehouse.wes.fulfillment-execution.task.TaskCompleted` | `task_id`, `station_id`, `work_unit_id`, `associate_id`, `duration_seconds`, `task_type`, `order_ref`? ([ADR-0040](../adr/0040-task-completed-carries-order-ref.md)), `line_no`? ([ADR-0041](../adr/0041-task-completed-carries-line-no.md)), `site_id`? ([ADR-0070](../adr/0070-task-completed-carries-site-id.md)), `batch_id`?, `batch_size`? ([ADR-0063](../adr/0063-work-batches-formed-at-assignment-behind-a-mode-gate.md), omitted on every non-batched completion) | wes-work-planning, labor-performance, inventory-storage (pick confirmation) |
| `com.warehouse.wes.fulfillment-execution.task.TaskCPTMissed` | `task_id`, `order_ref`, `task_type`, `cpt` | order-management |
| `com.warehouse.wes.fulfillment-execution.task.TaskWaitingForEquipment` | `task_id`, `task_type`, `site_id`, `missing_capabilities`, `cpt`?, `reported_at` — a Pending task whose equipment need no usable open session at its site provides, reported once per wait episode by `POST /equipment-wait-sweeps`; published on both topics and only with `EQUIPMENT_REQUIREMENTS=on` ([ADR-0079](../adr/0079-a-task-waiting-for-equipment-nobody-holds-is-reported-once-by-a-sweep.md)) | none yet |
| `com.warehouse.wes.fulfillment-execution.package.PackageManifested` | `package_id`, `order_ref`, `source_order_id`?, `cpt`? (the SLAM task's CPT, else the PACK task's), `weight_g`?, `site_id`? (the order's fulfillment site, omitted when the order named none) ([ADR-0061](../adr/0061-package-manifested-carries-ship-correlation.md), [ADR-0065](../adr/0065-the-orders-site-travels-from-work-released-to-package-manifested.md)) | order-management, outbound-shipping |
| `com.warehouse.wes.fulfillment-execution.package.PackageDiverted` | `package_id` | exception-management (planned) ([ADR-0053](../adr/0053-promote-package-exception-facts-to-integration-topic.md)) |
| `com.warehouse.wes.fulfillment-execution.package.WeightDiscrepancyDetected` | `package_id`, `expected_g`, `actual_g` | exception-management (planned) ([ADR-0053](../adr/0053-promote-package-exception-facts-to-integration-topic.md)) |
| `com.warehouse.wes.fulfillment-execution.transfer.TransferPicked` / `TransferDispatched` / `TransferArrived` | `transfer_ref`, `demand_id`?, `work_unit_id`, `task_id`, `work_kind`, `site_id`?, `sku`?, `quantity`? (key and `subject` = the completing task id) | network-inventory-planning's transfer saga |
| `com.warehouse.wes.fulfillment-execution.workbatch.WorkBatchFormed` | `batch_id`, `station_id`, `cpt`, `formed_at`, `version`, `members[]` (`task_id`, `stop_seq`, `compartment`) — key and `subject` = batch id; published only with `PICK_BATCH_MODE` on ([ADR-0063](../adr/0063-work-batches-formed-at-assignment-behind-a-mode-gate.md)) | labor-performance, warehouse-console (planned) |
| `com.warehouse.wes.fulfillment-execution.workbatch.WorkBatchCompleted` | `batch_id`, `station_id`, `member_count`, `walk_seconds`, `completed_at`, `version` — the last open stop completed; `walk_seconds` is completion minus formation ([ADR-0063](../adr/0063-work-batches-formed-at-assignment-behind-a-mode-gate.md)) | labor-performance, warehouse-console (planned) |
| `com.warehouse.wes.fulfillment-execution.workbatch.WorkBatchAbandoned` | `batch_id`, `station_id`, `member_count`, `abandoned_at`, `version` — every member left without completing; the tasks themselves stay claimable through the ordinary sweep ([ADR-0063](../adr/0063-work-batches-formed-at-assignment-behind-a-mode-gate.md)) | labor-performance, warehouse-console (planned) |

### `TaskCompleted` and the `work_unit_id` enrichment

`work_unit_id` is the field that makes the feedback loop work. The *domain*
event carries only `TaskId` and `StationId`; the publisher looks the task back
up through `ports.TaskRepo` and reads `OrderRef()` — which was populated from
`WorkReleased.data.work_unit_id` when the task was created. So the value
Work Planning gets back is exactly the one it sent, and it can call
`RecordCompletion(workUnitId)` directly. `associate_id`, `duration_seconds`
and `task_type` are soft enrichments for labor-performance (ADR-0014,
ADR-0023), omitted when unavailable.

### `TaskCPTMissed` and `PackageManifested` — the promise feedback loop (ADR-0025)

These two events are the fulfillment-execution half of order-management
ADR 0014 §5's promise feedback loop: order-management's `RepromiseOrder`
consumer reacts to them to recompute — and, if it moved, re-promise — the
affected shipment group's delivery date. `TaskCPTMissed` needs no
repo-lookup enrichment: every field comes straight off the domain event.
Since [ADR-0061](../adr/0061-package-manifested-carries-ship-correlation.md)
`PackageManifested` gains a best-effort, fail-soft one: the payload's
optional ship-correlation fields (`source_order_id`, `cpt`) are resolved
from the order's tasks at encode time.

`TaskCPTMissed` is raised by the Clock-driven CPT-missed sweep (`POST
/tasks/sweep-cpt-misses`) for a task still open (Pending or Claimed) at
or past its CPT, and **re-fires on every sweep pass** for as long as the
task stays overdue — each pass is a new occurrence with a new `id`, so a
consumer must dedupe on its own business key.

`PackageManifested` is raised alongside `LabelApplied` — additively,
never in its place — when a package passes its SLAM weigh-check. A
diverted package (weight outside tolerance) was **not** manifested and
does not raise this event.

### `PackageDiverted` and `WeightDiscrepancyDetected` — the promoted SLAM exception facts (ADR-0053)

When SLAM finds the weight outside tolerance it raises
`WeightDiscrepancyDetected` (the measurement) and `PackageDiverted` (the
divert to the problem-solve area). Both were analytics-only until
[ADR-0053](../adr/0053-promote-package-exception-facts-to-integration-topic.md)
promoted them to `warehouse.fulfillment.events` so the
exception-management context can open a problem-solve case on the divert:
same `type`, same `subject`/key (the package id) and **byte-identical
`data`** to the analytics occurrence — a wire test pins the bytes, not
just the fields. `LabelApplied`, `PackageSealed` and `LeaseExpired` stay
analytics-only.

## Events published — analytics (`warehouse.fulfillment.analytics`)

Same `type` strings, `dataschema` `urn:warehouse:fulfillment-execution:analytics:<EventName>:v1`:

| `type` | `data` fields |
| --- | --- |
| `...task.TaskCreated` | `task_id`, `task_type` |
| `...task.TaskClaimed` | `task_id`, `task_type`, `station_id` |
| `...task.LeaseExpired` | `task_id`, `task_type` |
| `...task.TaskCompleted` | `task_id`, `task_type`, `station_id`, `order_ref`?, `line_no`? |
| `...task.ItemPicked` | `task_id`, `task_type`, `sku`?, `gtin`?, `level`?, `added_eaches`?, `picked_eaches`?, `planned_eaches`?, `order_ref`?, `line_no`? — one per accepted pick scan ([ADR-0069](../adr/0069-item-picked-is-raised-once-per-accepted-pick-scan.md)) |
| `...package.PackageSealed` | `package_id` |
| `...package.WeightDiscrepancyDetected` | `package_id`, `expected_g`, `actual_g` — also published on the integration topic ([ADR-0053](../adr/0053-promote-package-exception-facts-to-integration-topic.md)) |
| `...package.LabelApplied` | `package_id` |
| `...package.PackageDiverted` | `package_id` — also published on the integration topic ([ADR-0053](../adr/0053-promote-package-exception-facts-to-integration-topic.md)) |
| `...package.PackageManifested` | `package_id`, `order_ref`, `task_type`, `station_id`, `on_time`, `resolved` |
| `...workbatch.WorkBatchFormed` | `batch_id`, `station_id`, `cpt`, `formed_at`, `version`, `members[]` — byte-identical `data` to the integration occurrence ([ADR-0063](../adr/0063-work-batches-formed-at-assignment-behind-a-mode-gate.md)); not projected yet (wave 4's batch-effectiveness report reads them) |
| `...workbatch.WorkBatchCompleted` | `batch_id`, `station_id`, `member_count`, `walk_seconds`, `completed_at`, `version` ([ADR-0063](../adr/0063-work-batches-formed-at-assignment-behind-a-mode-gate.md)) |
| `...workbatch.WorkBatchAbandoned` | `batch_id`, `station_id`, `member_count`, `abandoned_at`, `version` ([ADR-0063](../adr/0063-work-batches-formed-at-assignment-behind-a-mode-gate.md)) |

`ItemArrivedAtRebin` and `OrderConsolidated` (ADR-0016) are in-process only
and are not published on either topic.

## Events consumed

| Source context | Topic | Full `type` | Effect here |
| --- | --- | --- | --- |
| `wes-work-planning` | `warehouse.work-planning.events` | `com.warehouse.wes.work-planning.workunit.WorkReleased` | Creates a `Task` via the `CreateTask` use case |
| `process-path-management` | `warehouse.process-path-management.events` | `com.warehouse.wes.process-path-management.processpath.ProcessPathCreated` / `ProcessPathUpdated` / `ProcessPathDeactivated` | Maintains the in-memory process-path catalogue |
| `product-master` | `warehouse.product-master.events` | `com.warehouse.wms.product-master.product.ProductPackLevelDeclared` / `ProductPackLevelRetired` | Version-guarded upsert of the local PackView that resolves a scanned GTIN ([ADR-0054](../adr/0054-case-and-each-pick-scans-and-break-case-task.md)); always on |
| `product-master` | `warehouse.product-master.events` | `com.warehouse.wms.product-master.product.ProductClassified` | Version-guarded upsert of the local classification copy read by `SealPackage` ([ADR-0039](../adr/0039-product-classification-local-copy.md)); only with `PRODUCT_CLASSIFICATION_MODE=kafka` |
| `task-interleaving` | `warehouse.task-interleaving.events` | `com.warehouse.wes.task-interleaving.stationtrip.InterleavingHintIssued` | Supersedes the station's row of `interleaving_hints`; `ClaimNext` reads it as an advisory tie-break inside one priority band ([ADR-0051](../adr/0051-interleaving-hints-advise-claimnext.md)) |

Consumers dispatch on the **full** `type` string — never a short name, never a
suffix match — and silently ignore unknown types, so new event types upstream
cannot break them. A `WorkReleased` looks like:

```json
{
  "specversion": "1.0",
  "id": "11111111-1111-4111-8111-111111111111",
  "source": "/warehouse/wes-work-planning",
  "type": "com.warehouse.wes.work-planning.workunit.WorkReleased",
  "subject": "wu-8a1f",
  "time": "2026-08-23T09:00:00Z",
  "datacontenttype": "application/json",
  "dataschema": "urn:warehouse:wes-work-planning:events:WorkReleased:v1",
  "data": {
    "path_id": "pick-zone-a",
    "work_unit_id": "wu-8a1f",
    "cpt": "2026-08-23T18:00:00Z",
    "ref": "order-4471"
  }
}
```

Mapping into this context's model (the Anti-Corruption Layer):

| From | To | How |
| --- | --- | --- |
| `data.path_id` | `task.Type` | process-path catalogue lookup, longest `matchPrefix` wins (`pick-zone-a`→`PICK`); no match is a hard error, never a default ([ADR-0017](../adr/0017-process-path-catalogue-as-configuration.md)) |
| `data.work_unit_id` | `shared.OrderRef` | direct |
| `data.cpt` | `shared.CPT` | RFC 3339 → `time.Time` |
| *(from the matched path)* | `shared.CapabilitySet` | the path definition's `requiredCapabilities` |
| `data.ref` | `Task.SourceOrderId` | order work only, never transfer work (its `ref` is a demand id); published as `TaskCompleted.order_ref` ([ADR-0040](../adr/0040-task-completed-carries-order-ref.md)) |
| `data.line_no` | `Task.SourceLineNo` | optional; valid range 1..2147483647 (32-bit, the `source_line_no` column width); a larger value is ignored (line unknown, WARN with the event id) and the task is still created, so it never fails the insert or dead-letters the message; order work only, never transfer work; never parsed from `work_unit_id`; published as `TaskCompleted.line_no` ([ADR-0041](../adr/0041-task-completed-carries-line-no.md)) |

### Invalid and legacy messages

A message that is not a valid CloudEvents 1.0 event — bad JSON, a missing
required attribute, a wrong `specversion`, or the retired flat
`event_id`/`event_type`/`occurred_at` envelope — is a deterministic poison
message. It is never parsed any other way and never retried:

- the `WorkReleased` consumer dead-letters it to
  `warehouse.work-planning.events.dlq` (ADR-0029);
- the process-path catalogue consumer and the analytics projector log it at
  WARN (topic/partition/offset) and commit past it.

### Idempotency

Kafka delivers at least once, so every consumer is idempotent by
construction. Before creating a task the `WorkReleased` consumer calls
`ProcessedEvents.MarkProcessed(ctx, id)` with the CloudEvents `id`, which
returns `true` only if this call newly recorded it:

- **New id** → create the `Task`.
- **Already present** → skip and acknowledge anyway.

Postgres backs this with `processed_events (event_id TEXT PRIMARY KEY,
processed_at TIMESTAMPTZ)` — the column keeps its name and now stores the
CloudEvents `id`; the primary-key constraint *is* the deduplication. The
in-memory adapter uses a mutex-guarded map. A unit test feeds the same `id`
twice and asserts exactly one task exists.

Consumer group: `WORK_RELEASED_CONSUMER_GROUP`, default `fulfillment-execution`.

## Smoke-testing the real thing

With the shared broker from the `warehouse-infra` k3s cluster reachable at
`localhost:9092`:

```bash
# Consume: publish a WorkReleased CloudEvent and watch a Task appear
kafka-console-producer.sh --broker-list localhost:9092 \
  --topic warehouse.work-planning.events <<'EOF'
{"specversion":"1.0","id":"11111111-1111-4111-8111-111111111111","source":"/warehouse/wes-work-planning","type":"com.warehouse.wes.work-planning.workunit.WorkReleased","subject":"wu-8a1f","time":"2026-08-23T09:00:00Z","datacontenttype":"application/json","dataschema":"urn:warehouse:wes-work-planning:events:WorkReleased:v1","data":{"path_id":"pick-zone-a","work_unit_id":"wu-8a1f","cpt":"2026-08-23T18:00:00Z","ref":"order-4471"}}
EOF
curl -sS localhost:8080/queues/PICK/depth

# Publish: complete a task with EVENT_PUBLISHER=kafka and watch it land
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic warehouse.fulfillment.events --from-beginning
```

Sending the same `id` twice must still produce exactly one task — that is the
idempotency guarantee, and it is worth verifying by hand at least once.
