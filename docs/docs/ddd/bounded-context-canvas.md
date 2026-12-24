---
id: bounded-context-canvas
title: Bounded context canvas
sidebar_label: Bounded context canvas
sidebar_position: 11
description: The ddd-crew Bounded Context Canvas v5 for Fulfillment Execution — purpose, strategic classification, domain roles, every inbound and outbound message mapped to a real route, MCP tool or Kafka topic, business decisions, assumptions and open questions.
---

# Bounded context canvas

[ddd-crew Bounded Context Canvas v5](https://github.com/ddd-crew/bounded-context-canvas).
Every message row maps to a real route in
`internal/adapters/inbound/http/router.go`, a real MCP tool in
`internal/adapters/inbound/mcp/`, or a real Kafka topic and CloudEvents type
in the consumers and publishers.

## Canvas at a glance

Two pictures of the sections below, laid out like the ddd-crew canvas:
first the inbound collaborators feeding this context (purpose, domain roles
and the business decisions it enforces), then the outbound collaborators it
calls or notifies. Arrows follow the message type: **solid blue**
commands (`cmd`), **dotted green** queries (`qry`), **thick orange** events
(`evt`); each arrow names its channel and the messages it carries. Box shapes
mark the collaborator kind: rounded = people, UI or any client; blue =
sibling bounded context; double border = external system or platform;
grey = this context's own projector, reports or dead-letter path; dashed =
published today with no consumer. Channel names on the arrows are
abbreviated (REST, MCP, Kafka, HTTP, port); the Inbound and Outbound
Communication tables carry the exact route, tool, topic and CloudEvents
type for every message.

### Inbound

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 14, "rankSpacing": 40, "padding": 6}}}%%
flowchart LR
    classDef bc fill:#fff3bf,stroke:#e67700,stroke-width:1.5px,color:#000
    classDef card fill:#fff9db,stroke:#f08c00,color:#000,text-align:left
    classDef ctx fill:#e7f5ff,stroke:#1c7ed6,color:#000
    classDef actor fill:#fff4e6,stroke:#e8590c,color:#000
    classDef ext fill:#ffe3e3,stroke:#c92a2a,color:#000
    classDef self fill:#f1f3f5,stroke:#868e96,color:#000
    classDef none fill:#f8f9fa,stroke:#adb5bd,stroke-dasharray:5 5,color:#495057
    subgraph IN["Inbound - who commands, queries or feeds it"]
        direction TB
        in0(["Station clients, Pack,<br/>SLAM and Rebin stations,<br/>console"]):::actor
        in1[["Scheduler (external)"]]:::ext
        in2["wes-work-planning"]:::ctx
        in3["process-path-management<br/>(opt-in)"]:::ctx
        in4["product-master (opt-in)"]:::ctx
        in5["workforce-management"]:::ctx
        in6["warehouse-ops-agent /<br/>console BFF"]:::ctx
        in7(["Any MCP host (no sibling<br/>caller in code)"]):::actor
    end
    subgraph BC["fulfillment-execution - Core subdomain - WES tier"]
        direction TB
        purpose["<b>Purpose</b><br/>Turn released work into physically completed work: each<br/>work unit becomes a Task a station pulls, held by at most<br/>one station under a lease, earliest CPT first; seal,<br/>SLAM-check and consolidate packages; report completions<br/>and missed CPTs."]:::card
        roles["<b>Domain roles</b><br/>- Execution context (task lifecycle, claim and lease)<br/>- Enforcer<br/>- Gateway to the floor (empty WCS seam)<br/>- Analysis side role (own throughput read model)"]:::card
        rules["<b>Business decisions it enforces</b><br/>- Dispatch is pull, never push<br/>- Priority is earliest CPT first, nothing else<br/>- A task is claimed at most once at a time; a lapsed lease<br/>returns it to the pool<br/>- Capabilities come from the registered station, not the<br/>request<br/>- Incompatible DOT hazard classes never share a package<br/>- A missed CPT is reported, not enforced"]:::card
        purpose ~~~ roles ~~~ rules
    end
    in0 -->|"cmd - REST<br/>Create task, Register station,<br/>Claim next task, Check in /<br/>out, Renew lease, Complete<br/>task, Seal package, Run SLAM<br/>weigh-check, Record arrival at<br/>Rebin"| BC
    in0 -.->|"qry - REST<br/>Package by id, packages for an<br/>order, Queue depth"| BC
    in1 -->|"cmd - REST<br/>Expire leases, Sweep CPT<br/>misses"| BC
    in2 ==>|"evt - Kafka<br/>warehouse.work-planning.events<br/>WorkReleased"| BC
    in3 ==>|"evt - Kafka<br/>warehouse.process-path-management.events<br/>ProcessPathCreated,<br/>ProcessPathUpdated,<br/>ProcessPathDeactivated"| BC
    in4 ==>|"evt - Kafka<br/>warehouse.product-master.events<br/>ProductClassified into a local<br/>copy"| BC
    in5 -.->|"qry - REST<br/>Installed capacity"| BC
    in6 -.->|"qry - REST<br/>Tasks for an order"| BC
    in6 -.->|"qry - MCP<br/>get_queue_status,<br/>find_claimable_work,<br/>diagnose_stuck_tasks,<br/>throughput and on-time-to-CPT<br/>reports"| BC
    in7 -->|"cmd - MCP<br/>complete_task"| BC
    linkStyle 0 stroke:#1971c2,stroke-width:1.5px
    linkStyle 1 stroke:#2f9e44,stroke-width:1.5px
    linkStyle 2 stroke:#1971c2,stroke-width:1.5px
    linkStyle 3 stroke:#e8590c,stroke-width:2.5px
    linkStyle 4 stroke:#e8590c,stroke-width:2.5px
    linkStyle 5 stroke:#e8590c,stroke-width:2.5px
    linkStyle 6 stroke:#2f9e44,stroke-width:1.5px
    linkStyle 7 stroke:#2f9e44,stroke-width:1.5px
    linkStyle 8 stroke:#2f9e44,stroke-width:1.5px
    linkStyle 9 stroke:#1971c2,stroke-width:1.5px
    class BC bc
```

### Outbound

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 14, "rankSpacing": 40, "padding": 6}}}%%
flowchart LR
    classDef bc fill:#fff3bf,stroke:#e67700,stroke-width:1.5px,color:#000
    classDef card fill:#fff9db,stroke:#f08c00,color:#000,text-align:left
    classDef ctx fill:#e7f5ff,stroke:#1c7ed6,color:#000
    classDef actor fill:#fff4e6,stroke:#e8590c,color:#000
    classDef ext fill:#ffe3e3,stroke:#c92a2a,color:#000
    classDef self fill:#f1f3f5,stroke:#868e96,color:#000
    classDef none fill:#f8f9fa,stroke:#adb5bd,stroke-dasharray:5 5,color:#495057
    BC["<b>fulfillment-execution - Core subdomain - WES tier</b>"]:::bc
    subgraph OUT["Outbound - whom it calls or notifies"]
        direction TB
        out0["wes-work-planning"]:::ctx
        out1["labor-performance"]:::ctx
        out2["order-management"]:::ctx
        out3["network-inventory-planning<br/>(transfer saga)"]:::ctx
        out4["facility-layout (opt-in)"]:::ctx
        out5["own analytics read side"]:::self
        out6["wes-work-planning<br/>operators (DLQ)"]:::self
        out7["WCS / equipment: no<br/>methods yet"]:::none
    end
    BC ==>|"evt - Kafka<br/>warehouse.fulfillment.events<br/>TaskCompleted"| out0
    BC ==>|"evt - Kafka<br/>warehouse.fulfillment.events<br/>TaskCompleted (associate,<br/>duration, task type)"| out1
    BC ==>|"evt - Kafka<br/>warehouse.fulfillment.events<br/>TaskCPTMissed,<br/>PackageManifested"| out2
    BC ==>|"evt - Kafka<br/>warehouse.fulfillment.events<br/>TransferPicked,<br/>TransferDispatched,<br/>TransferArrived"| out3
    BC -.->|"qry - REST (http mode)<br/>Location role lookup"| out4
    BC ==>|"evt - Kafka<br/>warehouse.fulfillment.analytics<br/>13 analytics events<br/>(10 always, 3 WorkBatch with<br/>PICK_BATCH_MODE=on)"| out5
    BC ==>|"evt - Kafka<br/>warehouse.work-planning.events.dlq<br/>poison or failed WorkReleased"| out6
    linkStyle 0 stroke:#e8590c,stroke-width:2.5px
    linkStyle 1 stroke:#e8590c,stroke-width:2.5px
    linkStyle 2 stroke:#e8590c,stroke-width:2.5px
    linkStyle 3 stroke:#e8590c,stroke-width:2.5px
    linkStyle 4 stroke:#2f9e44,stroke-width:1.5px
    linkStyle 5 stroke:#e8590c,stroke-width:2.5px
    linkStyle 6 stroke:#e8590c,stroke-width:2.5px
```

Source: the Inbound Communication and Outbound Communication tables of this
page, which map to `internal/adapters/inbound/{http,kafka,mcp}` and `internal/adapters/outbound/`. The diagram omits assumptions, verification metrics, open
questions and the ubiquitous language (sections below), the relationship
pattern per message (OHS, ACL, Conformist, Customer/Supplier - see the
tables) and anything the tables mark as deprecated or platform-only
(health probes).

## Name

**Fulfillment Execution** (`fulfillment-execution`, CloudEvents subdomain
`wes`, `source` `/warehouse/fulfillment-execution`).

## Purpose

Turn released work into physically completed work on the warehouse floor.
Each released work unit becomes a `Task` (Pick, Rebin, Pack or SLAM) that a
station **pulls** when it is free; the context guarantees that a task is
held by at most one station at a time (a time-boxed lease), that it is done
by a station with the right capabilities, and that the earliest CPT is
served first. It also seals packages (with DOT hazard segregation), runs the
SLAM weigh-check, consolidates an order's lines at Rebin, and reports
completions and missed CPTs back to planning, labour and order management.

## Strategic Classification

| Dimension | Value | Why |
| --- | --- | --- |
| **Domain** | **Core** | Pull-based dispatch with lease semantics is the throughput differentiator; see [Subdomain classification](./subdomain-classification.md) and [Core domain chart](./core-domain-chart.md). Pack and SLAM slices are Supporting and kept thin. |
| **Business model** | **Cost reduction / operational efficiency** | It earns nothing directly; it raises units per hour and on-time-to-CPT shipment, measured by the throughput and on-time-to-CPT reports ([ADR-0026](../adr/0026-on-time-to-cpt-kpi.md)). |
| **Evolution** | **Custom-built** | Built in-house, still gaining behaviour (claim compare-and-set, Rebin, package read model are recent ADRs). |

## Domain Roles

- **Execution context** — owns the task lifecycle (Pending → Claimed →
  Completed) and the claim/lease rules.
- **Enforcer** — enforces at-most-once claiming, capability matching, DOT
  segregation and the SLAM weigh tolerance.
- **Gateway to the floor (strategic)** — the only context that would talk to
  equipment (WCS), behind a deliberately empty anti-corruption seam
  ([ADR-0015](../adr/0015-wcs-equipment-anti-corruption-seam.md)).
- **Analysis context (side role)** — owns its own throughput and
  on-time-to-CPT read model (`cmd/fulfillment-projector`,
  `cmd/fulfillment-reports`).

## Inbound Communication

| Collaborator | Message | Type | Channel | Relationship |
| --- | --- | --- | --- | --- |
| `wes-work-planning` | `WorkReleased` | Event | Kafka `warehouse.work-planning.events`, `com.warehouse.wes.work-planning.workunit.WorkReleased` | Customer/Supplier, ACL on this side |
| `process-path-management` (opt-in) | `ProcessPathCreated` / `ProcessPathUpdated` / `ProcessPathDeactivated` | Event | Kafka `warehouse.process-path-management.events`, `com.warehouse.wes.process-path-management.processpath.*` (only with `PATH_CATALOGUE_SOURCE=kafka`) | Conformist on a Published Language |
| Station client / console | Create task | Command | REST `POST /tasks` (`Idempotency-Key` with Postgres) | OHS |
| Station client / console | Register station | Command | REST `POST /stations` | OHS |
| Station client | Claim next task | Command | REST `POST /stations/{stationId}/task-claims` | OHS |
| Station client | Check in / check out | Command | REST `POST /stations/{stationId}/check-ins`, `POST /stations/{stationId}/check-outs` | OHS |
| Station client | Renew lease | Command | REST `POST /tasks/{id}/lease-renewals` | OHS |
| Station client | Complete task | Command | REST `POST /tasks/{id}/completions` | OHS |
| Pack station | Seal package | Command | REST `POST /tasks/{id}/package-seals` | OHS |
| SLAM station | Run SLAM weigh-check | Command | REST `POST /packages/{id}/slam-runs` | OHS |
| Rebin station | Record arrival at Rebin | Command | REST `POST /rebin/arrivals` | OHS |
| Scheduler (external) | Expire leases | Command | REST `POST /task-lease-expirations` | OHS |
| Scheduler (external) | Sweep CPT misses | Command | REST `POST /cpt-miss-sweeps` | OHS |
| `warehouse-ops-agent` / console BFF | Tasks for an order | Query | REST `GET /tasks?orderRef=` | OHS |
| SLAM client / console | Package by id, packages for an order | Query | REST `GET /packages/{id}`, `GET /packages?orderRef=` | OHS |
| Any client | Queue depth | Query | REST `GET /queues/{taskType}/depth` | OHS |
| `workforce-management` | Installed capacity | Query | REST `GET /capacity/{capability}` | OHS |
| `warehouse-ops-agent` | Queue status, claimable work, stuck tasks | Query | MCP `get_queue_status`, `find_claimable_work`, `diagnose_stuck_tasks`; resource `queue://fulfillment/{type}/status`; prompt `triage_backlog` | OHS |
| Any MCP host (`warehouse-ops-agent` has no write path and never calls it) | Complete task | Command | MCP `complete_task` | OHS |
| `warehouse-ops-agent` | Throughput / on-time-to-CPT report | Query | MCP `get_fulfillment_throughput_report`, `get_on_time_to_cpt` (when `REPORTS_BASE_URL` is set), served by REST `GET /reports/throughput` on `cmd/fulfillment-reports` | OHS |

## Outbound Communication

| Collaborator | Message | Type | Channel | Relationship |
| --- | --- | --- | --- | --- |
| `wes-work-planning` | `TaskCompleted` | Event | Kafka `warehouse.fulfillment.events`, `com.warehouse.wes.fulfillment-execution.task.TaskCompleted` | Customer/Supplier feedback edge |
| `labor-performance` | `TaskCompleted` (with `associate_id`, `duration_seconds`, `task_type`) | Event | Kafka `warehouse.fulfillment.events`, `com.warehouse.wes.fulfillment-execution.task.TaskCompleted` | Published Language |
| `order-management` | `TaskCPTMissed` | Event | Kafka `warehouse.fulfillment.events`, `com.warehouse.wes.fulfillment-execution.task.TaskCPTMissed` | Published Language |
| `order-management` | `PackageManifested` | Event | Kafka `warehouse.fulfillment.events`, `com.warehouse.wes.fulfillment-execution.package.PackageManifested` | Published Language |
| `network-inventory-planning` (transfer saga) | `TransferPicked`, `TransferDispatched`, `TransferArrived` | Event | Kafka `warehouse.fulfillment.events`, `com.warehouse.wes.fulfillment-execution.transfer.<Event>` (raised when a transfer-kind task completes, [ADR-0036](../adr/0036-transfer-task-types-and-facts.md)) | Published Language |
| own analytics read side | 13 analytics events: 10 always (`TaskCreated`, `TaskClaimed`, `LeaseExpired`, `TaskCompleted`, `ItemPicked`, `PackageSealed`, `WeightDiscrepancyDetected`, `PackageDiverted`, `LabelApplied`, `PackageManifested`) and `WorkBatchFormed`, `WorkBatchCompleted`, `WorkBatchAbandoned` only with `PICK_BATCH_MODE=on` | Event | Kafka `warehouse.fulfillment.analytics`, `com.warehouse.wes.fulfillment-execution.<task, package or workbatch>.<Event>` | internal (same context) |
| `product-master` (opt-in) | `ProductClassified` into a local classification copy | Event | Kafka `warehouse.product-master.events`, `com.warehouse.wms.product-master.product.ProductClassified` (`PRODUCT_CLASSIFICATION_MODE=kafka`, ADR-0039) | Published Language, ACL on this side |
| `facility-layout` (opt-in) | Location role lookup | Query | REST `GET /locations/{locationCode}` (`LOCATION_ROLE_MODE=http`) | Conformist behind ACL |
| `wes-work-planning` (operators) | Poison or failed `WorkReleased` | Event | Kafka `warehouse.work-planning.events.dlq` (`EVENT_PUBLISHER=kafka`) | — |
| WCS / equipment | none | — | none — `ports.EquipmentCommandPort` has no methods | strategic only |

## Ubiquitous Language

The full glossary is on [Ubiquitous language](../business-context/ubiquitous-language.md).
Top terms:

- **Task** — a unit of physical work with a type, a CPT and required
  capabilities.
- **claimNext** — pull dispatch: the station asks, the context answers with
  the earliest-CPT task it can do.
- **Lease** — a time-boxed claim (5 minutes by default) that returns the task
  to the pool on expiry.
- **CPT** — Critical Pull Time, the deadline that sets priority.
- **Station / Capability** — a work position and what it is certified and
  equipped for.
- **Package / Seal / SLAM** — the Pack output, closing it, and the
  weigh-check that labels or diverts it.
- **Rebin / OrderConsolidation** — fan-in of an order's lines before Pack.

## Business Decisions

- Dispatch is **pull, never push** — there is no `assign(task, station)`
  ([ADR-0002](../adr/0002-pull-based-claimnext-dispatch.md),
  [Why pull, not push](../business-context/why-pull-not-push.md)).
- Priority is **earliest CPT first**, nothing else.
- A task is claimed **at most once at a time**; a lapsed lease silently
  returns it to the pool
  ([ADR-0003](../adr/0003-lease-based-at-most-once-claiming.md)).
- Capabilities are read from the **registered station**, not from the
  request.
- A weigh-check outside **±0.05** of the expected weight **diverts** the
  package — a domain outcome, not an error.
- Items with incompatible **DOT hazard classes** may not share a package
  ([ADR-0010](../adr/0010-package-segregation-and-sort-lane.md)).
- A missed CPT is **reported, not enforced**, and re-reported on every sweep
  ([ADR-0025](../adr/0025-cpt-missed-sweep-and-package-manifested.md)).
- The PACK task for a multi-line order is created **once, when the last
  line reaches Rebin** ([ADR-0016](../adr/0016-rebin-and-order-consolidation.md)).

## Assumptions

- `wes-work-planning` releases work at the right rate; this context does not
  throttle intake.
- An external scheduler calls `POST /task-lease-expirations` and
  `POST /cpt-miss-sweeps`; no code in this repository schedules them.
  The Helm chart ships `CronJob`s for both, on by default (`sweeps.enabled`;
  every minute / every 5 minutes; [ADR-0037](../adr/0037-sweeps-scheduled-by-cronjob-default-on.md)).
- `WorkReleased.data.work_unit_id` is a stable correlation key, reused as
  `orderRef` and returned as `work_unit_id` on `TaskCompleted`.
- Hazard classification and location roles fail open: if the lookup is
  disabled or unavailable, sealing and registration proceed.
- Downstream consumers deduplicate on the CloudEvents `id` (outbox retries
  reuse it) and on their own business key for `TaskCPTMissed`.

## Verification Metrics

| Metric | Where |
| --- | --- |
| Completions, lease expiries, weigh-check diverts, claim-to-complete seconds per task type, station and hour | `throughput_rollup` (analytics DB), `GET /reports/throughput` |
| On-time-to-CPT: packages manifested on time vs late | `throughput_rollup.packages_on_time_cpt` / `packages_late_cpt`, MCP `get_on_time_to_cpt` |
| Queue depth per task type | `GET /queues/{taskType}/depth`, MCP `get_queue_status` |
| Report freshness | `GET /reports/throughput/freshness` |
| OpenTelemetry metrics (task completions, HTTP, Kafka) | `internal/observability/metrics.go` ([ADR-0019](../adr/0019-standard-metrics-convention.md)) |

## Open Questions

- ~~Should a station have to be **checked in** before it can claim? Today
  `ClaimNext` ignores occupancy.~~ Decided 2026-12-13: with
  `CLAIM_REQUIRES_CHECKIN=true` both `task-claims` and `work-batches` refuse a
  station nobody is checked in at with `409 station-not-checked-in`; the default
  is `true` since every in-fleet claimer checks in first, and `false` switches
  the rule off
  ([ADR-0071](../adr/0071-work-is-claimed-only-at-a-checked-in-station.md)).
- ~~Should `ItemPicked` be raised (item-level Pick), or removed from the
  catalogue?~~ Decided 2026-12-13: raised, once per accepted pick scan
  ([ADR-0069](../adr/0069-item-picked-is-raised-once-per-accepted-pick-scan.md)).
- Should `ItemArrivedAtRebin` and `OrderConsolidated` be published, and to
  whom?
- ~~Who owns the **schedule** for the lease and CPT sweeps in production?~~
  Decided 2026-10-06: the chart's `CronJob`s, on by default — `expire-leases`
  every minute, `sweep-cpt-misses` every 5 minutes, both configurable per
  environment ([ADR-0037](../adr/0037-sweeps-scheduled-by-cronjob-default-on.md)).
  `TaskCPTMissed` volume scales with the CPT sweep's frequency.
- When does the WCS seam get its first method, and which vendor protocol
  does it translate?
- MCP governance: authentication was removed fleet-wide
  ([ADR-0022](../adr/0022-remove-rest-mcp-auth.md)); the governance charter
  §7–§8 remain unmet.
