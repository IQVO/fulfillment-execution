---
id: domain-events
title: Domain events
sidebar_label: Domain events
sidebar_position: 3
description: All twenty past-tense domain events raised by this bounded context — full CloudEvents type, topic, partition key, payload, producing use case and known consumers — plus the events consumed from upstream.
---

# Domain events

Twenty past-tense facts, all defined in `internal/domain/shared/events.go`.
Every one satisfies the same tiny interface:

```go
type DomainEvent interface {
    EventName() string
    OccurredAt() time.Time
}
```

Events are **deliberately thin** — most carry only the aggregate id.
Enrichment for the wire happens in the outbound adapter, never on the event
itself (see "Why the events stay thin" below).

## How an event leaves the process

A use case hands its events to `ports.EventPublisher`. What happens next is
decided at the composition root (`internal/composition/publisher.go`):

| `EVENT_PUBLISHER` | `DATABASE_URL` | What `Publish` does |
| --- | --- | --- |
| `log` (default) | any | Logs the event to stdout. Nothing reaches Kafka. |
| `kafka` | set | Runs **two encoders** inside the use case's own transaction — the integration encoder (`internal/adapters/outbound/kafka/publisher.go`) and the analytics encoder (`analytics_publisher.go`) — and inserts one `outbox_events` row per encoded message. The in-process relay in `cmd/execution` drains the rows onto Kafka in id order ([ADR-0020](../adr/0020-transactional-outbox.md)). `cmd/mcp` only inserts; it never runs the relay. |
| `kafka` | unset | Same two encoders, written straight to the broker through `events.MultiPublisher` (no transaction to bind them to). |

Each encoder has an **allowlist**. An event outside it is skipped, not
errored — that is how the two Rebin events stay in-process.

## Wire conventions (all published events)

- **Envelope:** CloudEvents 1.0, structured content mode, built only by
  `internal/adapters/kafka/cloudevents` (official `sdk-go/v2/event`); Kafka
  header `content-type: application/cloudevents+json; charset=UTF-8`
  ([ADR-0032](../adr/0032-cloudevents-mandatory-envelope.md)).
- **`type`:** `com.warehouse.wes.fulfillment-execution.<entity>.<EventName>`,
  where `entity` is `task` or `package` (the raising aggregate).
- **`source`:** `/warehouse/fulfillment-execution`.
- **`dataschema`:** `urn:warehouse:fulfillment-execution:events:<EventName>:v1`
  on the integration topic, `urn:warehouse:fulfillment-execution:analytics:<EventName>:v1`
  on the analytics topic.
- **Partition key = `subject` = the raising aggregate's id** (task id or
  package id), written with the `kafkago.Hash` balancer, so every event of
  one aggregate lands on one partition, in order
  ([ADR-0035](../adr/0035-kafka-hash-partition-key.md)).
- **`id`:** UUID v4 minted once in `Encode` and persisted in the outbox row,
  so a relay retry republishes the same `id` (the consumer dedupe key).

## The catalogue

| Event | Full CloudEvents `type` | Raised by (use case) | Domain payload | `warehouse.fulfillment.events` (integration) `data` | `warehouse.fulfillment.analytics` `data` |
| --- | --- | --- | --- | --- | --- |
| `TaskCreated` | `com.warehouse.wes.fulfillment-execution.task.TaskCreated` | `CreateTask` (REST `POST /tasks`, the `WorkReleased` consumer, and `ArriveAtRebin` on consolidation) | `TaskId` | — | `task_id`, `task_type` |
| `TaskAvailable` | `com.warehouse.wes.fulfillment-execution.task.TaskAvailable` | `CreateTask` (every creation path, right after `TaskCreated`) and `ExpireLeases` (a freed task re-enters the pool, next to `LeaseExpired`) | `TaskId` (the payload is resolved from the task row in the same transaction) | `task_id`, `task_type`, `site_id`, `from_location`, `to_location`, `required_capabilities`, `cpt`?, `priority_band`, `available_at`; only for tasks with a determinable location: RELOCATE and REPLENISH (their planned bins) and a PICK whose plan carries both a site and a pick face — a pick missing either is not announced (`Task.Placement()`, [ADR-0049](../adr/0049-task-pool-events-task-available-and-task-claimed.md), [ADR-0050](../adr/0050-replenish-tasks-execute-pick-face-replenishment.md), [ADR-0062](../adr/0062-pick-tasks-are-announced-to-the-open-task-pool.md)) | — |
| `TaskClaimed` | `com.warehouse.wes.fulfillment-execution.task.TaskClaimed` | `ClaimNext` | `TaskId`, `StationId` | `task_id`, `task_type`, `station_id`, `claimed_at` ([ADR-0049](../adr/0049-task-pool-events-task-available-and-task-claimed.md)) | `task_id`, `task_type`, `station_id` |
| `LeaseExpired` | `com.warehouse.wes.fulfillment-execution.task.LeaseExpired` | `ExpireLeases` | `TaskId` | — | `task_id`, `task_type` |
| `TaskCompleted` | `com.warehouse.wes.fulfillment-execution.task.TaskCompleted` | `CompleteTask` (REST and MCP `complete_task`) | `TaskId`, `StationId` | `task_id`, `station_id`, `work_unit_id`, `associate_id`?, `duration_seconds`?, `task_type`?, `order_ref`? ([ADR-0040](../adr/0040-task-completed-carries-order-ref.md)), `line_no`? ([ADR-0041](../adr/0041-task-completed-carries-line-no.md)), `site_id`? ([ADR-0070](../adr/0070-task-completed-carries-site-id.md)); RELOCATE tasks only: `sku`, `from_bin`, `to_bin`, `quantity`, `relocation_ref` ([ADR-0047](../adr/0047-relocate-tasks-execute-slot-plan-moves.md)); REPLENISH tasks only: `sku`, `from_bin`, `to_bin`, `quantity`, `request_ref` ([ADR-0050](../adr/0050-replenish-tasks-execute-pick-face-replenishment.md)) | `task_id`, `task_type`, `station_id`, `order_ref`?, `line_no`? |
| `TaskCPTMissed` | `com.warehouse.wes.fulfillment-execution.task.TaskCPTMissed` | `SweepCPTMisses` | `TaskId`, `OrderRef`, `TaskType`, `CPT` | `task_id`, `order_ref`, `task_type`?, `cpt` | — |
| `ItemPicked` | `com.warehouse.wes.fulfillment-execution.task.ItemPicked` | `ConfirmPickScan` (once per ACCEPTED scan, `POST /tasks/{id}/scans`; never `CompleteTask`; [ADR-0069](../adr/0069-item-picked-is-raised-once-per-accepted-pick-scan.md)) | `TaskId`, scan detail (`SKU`, `GTIN`, `Level`, `AddedEaches`, `PickedEaches`, `PlannedEaches`) | — | `task_id`, `task_type`, `sku`?, `gtin`?, `level`?, `added_eaches`?, `picked_eaches`?, `planned_eaches`?, `order_ref`?, `line_no`? |
| `PackageSealed` | `com.warehouse.wes.fulfillment-execution.package.PackageSealed` | `SealPackage` | `PackageId` | — | `package_id` |
| `WeightDiscrepancyDetected` | `com.warehouse.wes.fulfillment-execution.package.WeightDiscrepancyDetected` | `RunSlam` (outside tolerance) | `PackageId`, `ExpectedWeight`, `ActualWeight` | `package_id`, `expected_g`, `actual_g` ([ADR-0053](../adr/0053-promote-package-exception-facts-to-integration-topic.md)) | `package_id`, `expected_g`, `actual_g` |
| `PackageDiverted` | `com.warehouse.wes.fulfillment-execution.package.PackageDiverted` | `RunSlam` (outside tolerance) | `PackageId` | `package_id` ([ADR-0053](../adr/0053-promote-package-exception-facts-to-integration-topic.md)) | `package_id` |
| `LabelApplied` | `com.warehouse.wes.fulfillment-execution.package.LabelApplied` | `RunSlam` (within tolerance) | `PackageId` | — | `package_id` |
| `PackageManifested` | `com.warehouse.wes.fulfillment-execution.package.PackageManifested` | `RunSlam` (within tolerance, alongside `LabelApplied`) | `PackageId`, `OrderRef` | `package_id`, `order_ref` | `package_id`, `order_ref`, `task_type`, `station_id`, `on_time`, `resolved` |
| `TransferPicked` | `com.warehouse.wes.fulfillment-execution.transfer.TransferPicked` | `CompleteTask` (task with a TRANSFER_PICK correlation block) | `TaskId`, correlation block | `transfer_ref`, `demand_id`?, `work_unit_id`, `task_id`, `work_kind`, `site_id`?, `sku`?, `quantity`? | — |
| `TransferDispatched` | `com.warehouse.wes.fulfillment-execution.transfer.TransferDispatched` | `CompleteTask` (TRANSFER_DISPATCH) | `TaskId`, correlation block | same shape as `TransferPicked` | — |
| `TransferArrived` | `com.warehouse.wes.fulfillment-execution.transfer.TransferArrived` | `CompleteTask` (TRANSFER_ARRIVAL) | `TaskId`, correlation block | same shape as `TransferPicked` | — |
| `WorkBatchFormed` | `com.warehouse.wes.fulfillment-execution.workbatch.WorkBatchFormed` | `FormWorkBatch` (only with `PICK_BATCH_MODE=on`) | `BatchId`, `StationId`, CPT, member facts, version | `batch_id`, `station_id`, `cpt`, `formed_at`, `version`, `members[]` (`task_id`, `stop_seq`, `compartment`) ([ADR-0063](../adr/0063-work-batches-formed-at-assignment-behind-a-mode-gate.md)) | same `data` |
| `WorkBatchCompleted` | `com.warehouse.wes.fulfillment-execution.workbatch.WorkBatchCompleted` | `CompleteTask` (the last open member completes) | `BatchId`, `StationId`, member count, walk seconds, version | `batch_id`, `station_id`, `member_count`, `walk_seconds`, `completed_at`, `version` | same `data` |
| `WorkBatchAbandoned` | `com.warehouse.wes.fulfillment-execution.workbatch.WorkBatchAbandoned` | `ExpireLeases` (the last open member detaches) | `BatchId`, `StationId`, member count, version | `batch_id`, `station_id`, `member_count`, `abandoned_at`, `version` | same `data` |
| `ItemArrivedAtRebin` | *(none — never encoded)* | `ArriveAtRebin` | `OrderRef`, `LineId` | — | — |
| `OrderConsolidated` | *(none — never encoded)* | `ArriveAtRebin` (completing arrival) | `OrderRef` | — | — |

`?` marks a field tagged `omitempty` — omitted when the value is unavailable
(no occupant checked in, no recorded claim, task no longer found). The
partition key is the task id for every `task.*` row, the package id for
every `package.*` row and the batch id for every `workbatch.*` row.

Source: `internal/domain/shared/events.go`,
`internal/adapters/outbound/kafka/publisher.go` (`inIntegrationContract`,
`TaskCompletedData`, `TaskCPTMissedData`, `PackageManifestedData`,
`PackageDivertedData`, `WeightDiscrepancyDetectedData`),
`internal/adapters/outbound/kafka/task_pool_events.go` (`TaskAvailableData`,
`TaskClaimedData`),
`internal/adapters/outbound/kafka/analytics_publisher.go`
(`inAnalyticsContract`, `marshalData`), `apis/asyncapi.yaml`.

:::caution[Published is not the same as defined]
Only **`TaskAvailable`, `TaskClaimed`, `TaskCompleted`, `TaskCPTMissed`,
`PackageManifested`, `PackageDiverted` and `WeightDiscrepancyDetected`**
(plus the three transfer facts and the three `WorkBatch*` facts) form the integration contract — the two
package exception facts were promoted from the analytics topic for
exception-management ([ADR-0053](../adr/0053-promote-package-exception-facts-to-integration-topic.md)).
Ten events go to the analytics topic (`TaskCreated`, `TaskClaimed`,
`LeaseExpired`, `TaskCompleted`, `ItemPicked`, `PackageSealed`,
`WeightDiscrepancyDetected`, `LabelApplied`, `PackageDiverted` and
`PackageManifested`), plus the three `WorkBatch*` occurrences, which are
published on both topics only with `PICK_BATCH_MODE=on` — thirteen in all
(`inAnalyticsContract`); `TaskAvailable`, `TaskCPTMissed`, the three
transfer facts and the two Rebin events never go there. `ItemArrivedAtRebin` and
`OrderConsolidated` (ADR-0016) are in neither allowlist and are not in
`apis/asyncapi.yaml`; if they are ever published their entity would be
`orderconsolidation`.

`ItemPicked` is raised by `ConfirmPickScan` once per accepted pick scan
([ADR-0069](../adr/0069-item-picked-is-raised-once-per-accepted-pick-scan.md)):
per scan, not per each (a CASE scan of 2 x 12 is one occurrence with
`added_eaches` 24), published in the scan's unit of work, so each accepted
scan adds one outbox row on the analytics topic. Rejected scans and
`CompleteTask` raise none. It is analytics-only; this service's projector
acknowledges and ignores it.
:::

## Who consumes what

| Topic | `type` | Consumer | Effect |
| --- | --- | --- | --- |
| `warehouse.fulfillment.events` | `com.warehouse.wes.fulfillment-execution.task.TaskCompleted` | `wes-work-planning` | `RecordCompletion(work_unit_id)` — the drum-buffer-rope feedback edge |
| `warehouse.fulfillment.events` | `com.warehouse.wes.fulfillment-execution.task.TaskCompleted` | `labor-performance` | Per-associate / per-task-type attribution ([ADR-0014](../adr/0014-labor-performance-integration-hooks.md), [ADR-0023](../adr/0023-task-type-on-wire.md)) |
| `warehouse.fulfillment.events` | `com.warehouse.wes.fulfillment-execution.task.TaskCPTMissed`, `com.warehouse.wes.fulfillment-execution.package.PackageManifested` | `order-management` | `RepromiseOrder` promise feedback loop ([ADR-0025](../adr/0025-cpt-missed-sweep-and-package-manifested.md)) |
| `warehouse.fulfillment.events` | `...task.TaskAvailable`, `...task.TaskClaimed` | `task-interleaving` | Keeps its local copy of the open-task pool: `TaskAvailable` adds (or re-adds) a task, `TaskClaimed` removes it ([ADR-0049](../adr/0049-task-pool-events-task-available-and-task-claimed.md)) |
| `warehouse.fulfillment.events` | `...package.PackageDiverted`, `...package.WeightDiscrepancyDetected` | `exception-management` (planned) | Opens its problem-solve case on the divert ([ADR-0053](../adr/0053-promote-package-exception-facts-to-integration-topic.md)) |
| `warehouse.fulfillment.events` | `...transfer.TransferPicked`, `...transfer.TransferDispatched`, `...transfer.TransferArrived` | `network-inventory-planning` (transfer saga), destination receipt/stow | Transfer custody facts, one per completed transfer task, selected by `work_kind` ([ADR-0036](../adr/0036-transfer-task-types-and-facts.md)) |
| `warehouse.fulfillment.events` | `...workbatch.WorkBatchFormed`, `...workbatch.WorkBatchCompleted`, `...workbatch.WorkBatchAbandoned` | none on develop yet | Per-walk facts, published only with `PICK_BATCH_MODE=on`. The contract names `labor-performance` (batch-size reporting) as the intended consumer, but it has no handler for them (`x-no-consumer-reason` in `apis/asyncapi.yaml`). `TaskCompleted` carries optional `batch_id` / `batch_size` so a consumer can tell batched picks from single picks ([ADR-0063](../adr/0063-work-batches-formed-at-assignment-behind-a-mode-gate.md)) |
| `warehouse.fulfillment.analytics` | `...task.TaskClaimed`, `...task.TaskCompleted`, `...task.LeaseExpired`, `...package.WeightDiscrepancyDetected`, `...package.PackageManifested` | this service's `cmd/fulfillment-projector`, group `fulfillment-analytics` | Projects the throughput rollup ([Throughput report](../analytics/throughput-report.md)); every other analytics type is acknowledged without projecting |

The downstream consumers are the ones listed in `apis/asyncapi.yaml`; their
consumer-group ids live in their own repositories.

## Events consumed from other contexts

| Source | Topic | Full `type` | Consumer | Group | Effect |
| --- | --- | --- | --- | --- | --- |
| `wes-work-planning` | `warehouse.work-planning.events` | `com.warehouse.wes.work-planning.workunit.WorkReleased` | `internal/adapters/inbound/kafka/consumer.go` | `WORK_RELEASED_CONSUMER_GROUP` (default `fulfillment-execution`) | `CreateTask` — idempotent on the CloudEvents `id` via `processed_events`; a failure after 3 attempts (or any non-CloudEvent) is dead-lettered to `warehouse.work-planning.events.dlq` when `EVENT_PUBLISHER=kafka` wires the DLQ writer |
| `process-path-management` | `warehouse.process-path-management.events` | `com.warehouse.wes.process-path-management.processpath.ProcessPathCreated` / `ProcessPathUpdated` / `ProcessPathDeactivated` | `internal/adapters/outbound/kafkacatalog/consumer.go` | unique per process (`fulfillment-execution-process-path-catalogue-` + host, pid, start time), replays from the first offset | Rebuilds the in-memory process-path catalogue — **only when `PATH_CATALOGUE_SOURCE=kafka`** |

## Which use case raises what

```mermaid
flowchart LR
    CT["CreateTask"] --> TC["TaskCreated"]
    CT --> TA["TaskAvailable"]
    CN["ClaimNext"] --> TCL["TaskClaimed"]
    EL["ExpireLeases"] --> LE["LeaseExpired"]
    EL --> TA
    EL --> WBA["WorkBatchAbandoned"]
    CMP["CompleteTask"] --> TCP["TaskCompleted"]
    CMP -->|transfer task| TR["TransferPicked / TransferDispatched / TransferArrived"]
    CMP -->|last open member| WBC["WorkBatchCompleted"]
    FB["FormWorkBatch"] --> WBF["WorkBatchFormed"]
    SP["SealPackage"] --> PS["PackageSealed"]
    RS["RunSlam"] -->|within tolerance| LA["LabelApplied"]
    RS -->|within tolerance| PM["PackageManifested"]
    RS -->|outside tolerance| WD["WeightDiscrepancyDetected"]
    RS -->|outside tolerance| PD["PackageDiverted"]
    SW["SweepCPTMisses"] --> CM["TaskCPTMissed"]
    AR["ArriveAtRebin"] --> IA["ItemArrivedAtRebin"]
    AR -->|last line| CT
    AR -->|last line| OC["OrderConsolidated"]
    TCP ==>|Kafka| K[("warehouse.fulfillment.events")]
    CM ==>|Kafka| K
    PM ==>|Kafka| K
    PD ==>|Kafka| K
    WD ==>|Kafka| K
    TA ==>|Kafka| K
    TCL ==>|Kafka| K
    TR ==>|Kafka| K
    WBF ==>|Kafka| K
    WBC ==>|Kafka| K
    WBA ==>|Kafka| K
    TC -.->|analytics| A[("warehouse.fulfillment.analytics")]
    TCL -.-> A
    LE -.-> A
    TCP -.-> A
    PS -.-> A
    LA -.-> A
    PM -.-> A
    WD -.-> A
    PD -.-> A
    WBF -.-> A
    WBC -.-> A
    WBA -.-> A
```

Source: `internal/application/usecases/*.go` and the two encoders'
allowlists. Omits the log publisher; `ItemPicked` (raised by `ConfirmPickScan`, [ADR-0069](../adr/0069-item-picked-is-raised-once-per-accepted-pick-scan.md)) is not drawn. The
three `WorkBatch*` nodes are raised only with `PICK_BATCH_MODE=on`; the
integration encoder drops a `TaskAvailable` for a task with no determinable
location.

`RegisterStation`, `CheckInStation`, `CheckOutStation`, `RenewLease` and the
five reads (`GetQueueDepth`, `GetTasksByOrderRef`, `GetInstalledCapacity`,
`GetPackage`, `GetPackagesByOrderRef`) raise **nothing**. Registering or
staffing a station is an operational action with no existing fact that fits
it, and the deliberate choice was not to invent events just for symmetry.
`RenewLease` changes only the lease expiry.

## The calls with two facts

`RunSlam` publishes **two** events on each branch, in a single call:

```go
// outside tolerance
uc.Publisher.Publish(ctx,
    shared.NewWeightDiscrepancyDetected(packageId, expectedWeight, actualWeight, now),
    shared.NewPackageDiverted(packageId, now),
)
// within tolerance
uc.Publisher.Publish(ctx,
    shared.NewLabelApplied(packageId, now),
    shared.NewPackageManifested(packageId, p.OrderRef(), now),
)
```

They are separate on purpose. `WeightDiscrepancyDetected` is the
**measurement** — it carries both weights and is what a quality or
loss-prevention consumer wants. `PackageDiverted` is the **routing
decision**. On the pass branch, `LabelApplied` is the local fact and
`PackageManifested` is the promise-loop fact `order-management` keys on.

Note the argument order: the event is constructed as
`(packageId, expected, actual, now)` while the use case's own signature is
`Execute(ctx, packageId, actualWeight, expectedWeight)`. The API request body
names both fields explicitly (`actualWeight`, `expectedWeight`) so callers
are never relying on positional order.

## `TaskCPTMissed` re-fires

`SweepCPTMisses` changes no task state, so a task that stays open past its
CPT raises `TaskCPTMissed` again on every sweep pass — each a new occurrence
with a new `id`. A consumer must be idempotent on its own business key
(order-management's `RepromiseOrder` is designed for exactly that, per
ADR-0025).

## Why the events stay thin

`TaskCompleted` carries only `TaskId` and `StationId`. The wire format needs
`work_unit_id` so Work Planning can correlate the completion back to the
unit it released, plus `associate_id`, `duration_seconds` and `task_type`
for labor-performance.

None of those are added to the domain event. The integration encoder looks
the task back up through `ports.TaskRepo` (`OrderRef()`, `ClaimedAt()`,
`Type()`) and the station through `ports.StationRepo` (current occupant):

```go
t, err := p.Tasks.FindById(ctx, tc.TaskId)
...
data := TaskCompletedData{
    TaskId:     string(tc.TaskId),
    StationId:  string(tc.StationId),
    WorkUnitId: workUnitId, // enriched here, in the adapter
    ...
}
```

`work_unit_id` is an *integration* concern — it exists because a particular
downstream consumer needs a particular correlation key. Pushing it into the
domain event would make the domain model shaped by a consumer's needs. The
analytics encoder applies the same pattern for `task_type` and for the
on-time-to-CPT verdict on `PackageManifested`
([ADR-0026](../adr/0026-on-time-to-cpt-kpi.md)).

`associate_id` reflects whoever is checked in **at publish time**, not
necessarily whoever performed the whole task — a best-effort fact.

## Handling flags did not extend any event payload

The same discipline applied when `Task.Fragile`, `Task.GiftWrap`,
`Package.FragileHandling`, `Package.GiftWrapRequested` and
`Package.SortLane()` were added: `TaskCreated` still carries only `TaskId`,
and `PackageSealed` only `PackageId`. The flags are visible on the REST
responses (`TaskResponse.fragile` / `giftWrap`, `PackageResponse.fragileHandling`
/ `giftWrapRequested` / `sortLane`), which is where anything needing them
reads them today. `SortLane` is a WES-tier decision only — no WCS
integration exists to consume it
([ADR-0010](../adr/0010-package-segregation-and-sort-lane.md)).

See the [Events reference](../api-reference/events.md) for envelope examples
and the [Domain Message Flow](./domain-message-flow.md) page for the events
in end-to-end scenarios.
