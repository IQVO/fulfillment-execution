---
id: context-map
title: Context map
sidebar_label: Context map
sidebar_position: 1
description: The ddd-crew Context Mapping view of Fulfillment Execution — every upstream/downstream edge with its context-mapping patterns and technology, the code that proves it, and which edges are live, opt-in, or deliberately absent.
---

# Context map

`warehouse-systems` is a fleet of Go services, one bounded context each, plus
the WCS tier, reached through material-flow-control only. This page is this service's slice of
the fleet context map, drawn with the
[ddd-crew Context Mapping](https://github.com/ddd-crew/context-mapping)
vocabulary. It is honest about the difference between **live** (a real
topic or route, a real adapter, running code, on by default), **opt-in**
(the adapter exists but an env var switches it on), and **deliberately
absent** (a real relationship in the domain with no wire, by decision).

## Pattern legend

| Abbreviation | Pattern | Sits on |
| --- | --- | --- |
| **U / D** | Upstream / Downstream — who can change the contract and who must follow | each end of an edge |
| **OHS** | Open Host Service — a general-purpose protocol published for many clients | upstream end |
| **PL** | Published Language — a documented interchange format (here: CloudEvents types + `apis/asyncapi.yaml`, `apis/openapi.yaml`) | upstream end |
| **CF** | Conformist — downstream adopts the upstream model without translation | downstream end |
| **ACL** | Anti-Corruption Layer — downstream translates at its boundary | downstream end |
| **C/S** | Customer/Supplier — downstream's needs are a real input to upstream's planning | the edge |
| **P** | Partnership | the edge (none here) |
| **SK** | Shared Kernel | the edge (none here — no shared Go types or tables) |
| **Separate Ways** | No integration, by decision | — |

## The map

Every arrow points from **upstream to downstream** (the direction the model
flows), whatever the transport direction of the call.

```mermaid
flowchart LR
    subgraph WES["WES tier"]
        WP["wes-work-planning<br/>Core"]
        FE["fulfillment-execution<br/>Core, THIS CONTEXT"]
        PPM["process-path-management"]
        LP["labor-performance<br/>Supporting"]
        WFM["workforce-management<br/>Supporting"]
        OA["warehouse-ops-agent"]
        EM["exception-management<br/>planned (not built)"]
    end
    subgraph WMS["WMS tier"]
        OM["order-management<br/>Generic/Supporting"]
        IS["inventory-storage<br/>Core"]
        FL["facility-layout<br/>Generic"]
        PM["product-master<br/>Supporting"]
    end
    subgraph WCSTIER["WCS tier"]
        WCS["material-flow-control (WCS)<br/>Supporting"]
    end

    WP ==>|"U: PL / D: ACL - C/S<br/>Kafka com.warehouse.wes.work-planning.workunit.WorkReleased"| FE
    FE ==>|"U: OHS+PL / D: CF - C/S feedback<br/>Kafka com.warehouse.wes.fulfillment-execution.task.TaskCompleted"| WP
    FE ==>|"U: OHS+PL / D: CF<br/>Kafka ...fulfillment-execution.task.TaskCompleted"| LP
    FE ==>|"U: OHS+PL / D: CF<br/>Kafka ...task.TaskCPTMissed and ...package.PackageManifested"| OM
    FE -.->|"planned - U: OHS+PL / D: CF<br/>Kafka ...package.PackageDiverted and ...package.WeightDiscrepancyDetected (ADR-0053)"| EM
    FE -->|"U: OHS / D: CF<br/>REST GET /capacity/capability"| WFM
    FE -->|"U: OHS / D: CF<br/>MCP tools and REST GET /tasks?orderRef="| OA
    PPM -.->|"opt-in - U: PL / D: CF<br/>Kafka ...process-path-management.processpath.ProcessPath*"| FE
    PM -.->|"opt-in - U: PL / D: ACL, local copy<br/>Kafka com.warehouse.wms.product-master.product.ProductClassified"| FE
    FL -.->|"opt-in - U: OHS / D: ACL<br/>REST GET /locations/locationCode"| FE
    FE -.->|"opt-in - U: this / D: OHS, ACL seam<br/>REST POST /transport-requests (ports.EquipmentCommandPort)"| WCS
    WCS -.->|"opt-in - U: OHS+PL / D: CF<br/>Kafka ...material-flow-control.transportorder.TransportCompleted and four more facts"| FE

    classDef this fill:#2b6cb0,stroke:#1a365d,stroke-width:3px,color:#fff
    classDef absent stroke-dasharray: 6 4
    class FE this
    class WCS absent
```

Source: `internal/adapters/inbound/kafka/consumer.go`,
`internal/adapters/outbound/kafka/publisher.go`,
`internal/adapters/outbound/kafkacatalog/consumer.go`,
`internal/adapters/inbound/kafka/product_classified_consumer.go`,
`internal/adapters/outbound/productclassificationcopy/`,
`internal/adapters/outbound/facilitylayout/client.go`,
`internal/adapters/inbound/http/router.go`, `cmd/mcp/router.go`,
`internal/application/ports/equipment.go`, `apis/asyncapi.yaml`.
Thick arrows are Kafka (live when `EVENT_PUBLISHER=kafka`); thin solid
arrows are synchronous calls into this service; dotted arrows are opt-in or
absent. Omitted: edges between *other* contexts (see each service's own
map), this service's internal analytics topic
(`warehouse.fulfillment.analytics`, produced and consumed only by this
context), and browser clients (`warehouse-console` / the `web/` MFE), which
are not bounded contexts. Path parameters are written without braces in the
diagram labels.

## Relationships with evidence

| # | Upstream → Downstream | Patterns | Technology | Status | Evidence (this repo) |
| --- | --- | --- | --- | --- | --- |
| 1 | `wes-work-planning` → **this** | C/S; U: PL; D: **ACL** | Kafka `warehouse.work-planning.events`, `com.warehouse.wes.work-planning.workunit.WorkReleased`; group `WORK_RELEASED_CONSUMER_GROUP` (default `fulfillment-execution`) | **Live** (consumer always starts) | `internal/adapters/inbound/kafka/consumer.go` (`TypeWorkReleased`, `WorkReleasedData`, `handleClaimedEvent` → `CreateTask`) |
| 2 | **this** → `wes-work-planning` | C/S (feedback edge); U: OHS + PL; D: CF | Kafka `warehouse.fulfillment.events`, `com.warehouse.wes.fulfillment-execution.task.TaskCompleted` | **Live** with `EVENT_PUBLISHER=kafka` | `internal/adapters/outbound/kafka/publisher.go` (`encodeTaskCompleted`, `work_unit_id` enrichment) |
| 3 | **this** → `labor-performance` | U: OHS + PL; D: CF | Kafka `warehouse.fulfillment.events`, `com.warehouse.wes.fulfillment-execution.task.TaskCompleted` (`associate_id`, `duration_seconds`, `task_type`) | **Live** with `EVENT_PUBLISHER=kafka` | same publisher; [ADR-0014](../adr/0014-labor-performance-integration-hooks.md), [ADR-0023](../adr/0023-task-type-on-wire.md) |
| 4 | **this** → `order-management` | U: OHS + PL; D: CF | Kafka `warehouse.fulfillment.events`, `com.warehouse.wes.fulfillment-execution.task.TaskCPTMissed`, `com.warehouse.wes.fulfillment-execution.package.PackageManifested` | **Live** with `EVENT_PUBLISHER=kafka` | `publisher.go` (`encodeTaskCPTMissed`, `encodePackageManifested`); [ADR-0025](../adr/0025-cpt-missed-sweep-and-package-manifested.md) |
| 5 | **this** → `exception-management` | U: OHS + PL; D: CF | Kafka `warehouse.fulfillment.events`, `com.warehouse.wes.fulfillment-execution.package.PackageDiverted`, `com.warehouse.wes.fulfillment-execution.package.WeightDiscrepancyDetected` (promoted from the analytics topic; byte-identical data) | **Published**; consumer repo not built yet (dashed above) | `publisher.go` (`encodePackageDiverted`, `encodeWeightDiscrepancyDetected`); [ADR-0053](../adr/0053-promote-package-exception-facts-to-integration-topic.md) |
| 6 | **this** → `workforce-management` | U: OHS; D: CF | REST `GET /capacity/{capability}` (called by workforce-management) | **Live** | `internal/adapters/inbound/http/router.go`, `usecases.GetInstalledCapacity`; [ADR-0018](../adr/0018-installed-capacity-read-endpoint.md) |
| 7 | **this** → `warehouse-ops-agent` | U: OHS; D: CF | MCP Streamable HTTP (`cmd/mcp`, tools `get_queue_status`, `find_claimable_work`, `diagnose_stuck_tasks`, `complete_task`, plus `get_fulfillment_throughput_report` / `get_on_time_to_cpt` when `REPORTS_BASE_URL` is set); REST `GET /tasks?orderRef=` from the console BFF | **Live** | `cmd/mcp/router.go`, `internal/adapters/inbound/mcp/tools.go`; [ADR-0008](../adr/0008-mcp-inbound-adapter.md), [ADR-0013](../adr/0013-fulfillment-mfe-console-adoption.md) |
| 8 | `process-path-management` → **this** | U: PL; D: CF | Kafka `warehouse.process-path-management.events`, `com.warehouse.wes.process-path-management.processpath.ProcessPathCreated` / `ProcessPathUpdated` / `ProcessPathDeactivated`; per-process group | **Opt-in** (`PATH_CATALOGUE_SOURCE=kafka`; default `file` reads the same shape from YAML) | `internal/adapters/outbound/kafkacatalog/consumer.go`; [ADR-0017](../adr/0017-process-path-catalogue-as-configuration.md) |
| 9 | `product-master` → **this** | U: PL; D: **ACL** (`ports.ClassificationInfo`) over a local copy | Kafka `warehouse.product-master.events`, `com.warehouse.wms.product-master.product.ProductClassified` → table `product_classification_copy`, read per scanned SKU at seal time; group `PRODUCT_CLASSIFICATION_CONSUMER_GROUP` | **Opt-in** (`PRODUCT_CLASSIFICATION_MODE=kafka`; default permissive no-op; `http`, the former inventory-storage REST lookup, fails the boot) | `internal/adapters/inbound/kafka/product_classified_consumer.go`, `internal/adapters/outbound/productclassificationcopy/`; [ADR-0039](../adr/0039-product-classification-local-copy.md) (supersedes the live lookup of [ADR-0010](../adr/0010-package-segregation-and-sort-lane.md)) |
| 10 | `task-interleaving` → **this** | U: PL; D: **ACL** (`ports.InterleavingHint`) over a local copy | Kafka `warehouse.task-interleaving.events`, `com.warehouse.wes.task-interleaving.stationtrip.InterleavingHintIssued` → table `interleaving_hints` (one ACTIVE hint per station), read by `ClaimNext` as an advisory tie-break inside one priority band; group `TASK_INTERLEAVING_CONSUMER_GROUP` | **Opt-in** (`TASK_INTERLEAVING_MODE=kafka`; default permissive no-op, fail-open everywhere) | `internal/adapters/inbound/kafka/interleaving_hint_consumer.go`, `internal/adapters/outbound/interleavinghintcopy/`; [ADR-0051](../adr/0051-interleaving-hints-advise-claimnext.md) |
| 10b | `facility-layout` → **this** (events) | U: OHS; D: **ACL** (`ports.AisleAccessLookup`, `ports.SlotHandlingUnitLookup`) over a local copy | Kafka `warehouse.facility.events`, four types only (`com.warehouse.wms.facility-layout.aisle.AisleAccessProfileDeclared`; `com.warehouse.wms.facility-layout.locationslot.` + `LocationSlotRegistered`, `LocationSlotHandlingUnitDeclared`, `LocationSlotDecommissioned`) → tables `aisle_access_copy` and `slot_handling_unit_copy`, read at task creation to derive the equipment a task needs; group `FACILITY_LAYOUT_CONSUMER_GROUP` | **Opt-in** (`EQUIPMENT_REQUIREMENTS=shadow` or `on`; `off`, the default, starts no consumer) | `internal/adapters/inbound/kafka/facility_layout_consumer.go`, `internal/adapters/outbound/layoutcopy/`; [ADR-0073](../adr/0073-facility-layout-facts-are-copied-locally-to-derive-equipment-needs.md) |
| 10c | `equipment-management` → **this** (events) | U: OHS; D: **ACL** (`ports.EquipmentGrants`) over a local copy | Kafka `warehouse.equipment-management.events`, three types only (`com.warehouse.wms.equipment-management.session.EquipmentSignedOn`, `...session.EquipmentSignedOff`, `...equipmentunit.EquipmentAvailabilityChanged`) → tables `equipment_unit_copy` (status and the producer's version) and `equipment_session_copy` (keyed by session id), read at claim to add what the occupant's equipment grants, and, when a sign-off or a unit leaving service takes it away, to release the leases that depended on it (`TaskLeaseReleased`, no consumer yet), and, read through `ports.EquipmentSiteGrants` by a sweep, to report a task waiting for equipment nobody at its site holds (`TaskWaitingForEquipment`, [ADR-0077](../adr/0077-a-task-waiting-for-equipment-nobody-holds-is-reported-once-by-a-sweep.md), no consumer yet); grants are stored as published and the decoder validates their grammar; group `EQUIPMENT_CONSUMER_GROUP` | **Opt-in** (`EQUIPMENT_REQUIREMENTS=shadow` or `on`; `off`, the default, starts no consumer) | `internal/adapters/inbound/kafka/equipment_consumer.go`, `internal/adapters/outbound/equipmentcopy/`; [ADR-0074](../adr/0074-equipment-sessions-and-unit-status-are-copied-locally-to-grant-station-capabilities.md), [ADR-0076](../adr/0076-a-lease-is-released-when-the-equipment-it-needs-goes-away.md) |
| 11 | `facility-layout` → **this** | U: OHS; D: **ACL** (`ports.LocationRoleInfo`), conforming to the `LocationRole` vocabulary | REST `GET /locations/{locationCode}`, called once per `RegisterStation` with a `locationCode`, behind retry + circuit breaker | **Opt-in** (`LOCATION_ROLE_MODE=http` + `FACILITY_LAYOUT_BASE_URL`; default permissive no-op) | `internal/adapters/outbound/facilitylayout/`; [ADR-0024](../adr/0024-station-location-code-and-workcenter-role-check.md) |
| 12 | **this** ⇄ material-flow-control (the one door to the WCS tier) | U: this for the request, D: MFC; ACL seam on this side (`ports.EquipmentCommandPort`, no equipment vocabulary crosses it) | REST `POST /transport-requests` (+ cancellation) with `Idempotency-Key`, from a dispatcher outside any unit of work; Kafka `warehouse.material-flow-control.events`, the five facts `TransportAccepted`, `TransportRejected`, `ContainerArrivedAtStation`, `TransportCompleted`, `TransportFailed`, group `MATERIAL_FLOW_CONTROL_CONSUMER_GROUP`; publishes `TaskTransportExhausted` | **Opt-in** (`MATERIAL_FLOW_CONTROL_MODE=http` + `MATERIAL_FLOW_CONTROL_BASE_URL`; default `off`, no call and no consumer) | `internal/adapters/outbound/materialflow/`, `internal/adapters/inbound/kafka/material_flow_consumer.go`, `internal/application/ports/equipment.go`; [ADR-0067](../adr/0067-fulfillment-execution-requests-container-transports-from-material-flow-control.md), [ADR-0015](../adr/0015-wcs-equipment-anti-corruption-seam.md) |
| 13 | `inventory-storage`, `order-management` events → **this** | Separate Ways | none | **Deliberately absent** — stock and order facts reach this context only through what `wes-work-planning` releases (plus the opt-in product-master copy above); facility-layout's layout facts arrive through the opt-in copy of row 10b and its location-role lookup (row 11) | no consumer for those topics in `internal/adapters/inbound/kafka/` |

All REST and MCP surfaces are unauthenticated
([ADR-0022](../adr/0022-remove-rest-mcp-auth.md)). No Shared Kernel and no
Partnership exist: no Go type, table or library is shared with another
context — even the DOT segregation matrix is a deliberate, documented
duplicate of inventory-storage's (`internal/domain/package/segregation.go`).

## The control loop with Work Planning

Edges 1 and 2 form a closed loop: Work Planning releases, this service
executes, Work Planning learns that it landed — the **drum-buffer-rope
feedback edge: Execution → Orchestration**.

```mermaid
sequenceDiagram
    autonumber
    participant WP as wes-work-planning
    participant K1 as warehouse.work-planning.events
    participant FE as fulfillment-execution
    participant ST as Station (Pick)
    participant K2 as warehouse.fulfillment.events

    WP->>K1: evt: WorkReleased (path_id, work_unit_id, cpt, ref)
    K1->>FE: consume, filter on the full CloudEvents type
    FE->>FE: MarkProcessed(id), skip if already seen
    FE->>FE: CreateTask(PICK, cpt, orderRef = work_unit_id)
    ST->>FE: cmd: POST /stations/station-03/task-claims
    FE-->>ST: 200 earliest-CPT matching task, leased 5 min
    ST->>FE: cmd: POST /tasks/task-1/completions
    FE->>K2: evt: TaskCompleted (task_id, station_id, work_unit_id)
    K2->>WP: consume
    WP->>WP: RecordCompletion(work_unit_id)
```

Source: `internal/adapters/inbound/kafka/consumer.go`,
`internal/application/usecases/claim_next.go`,
`internal/application/usecases/complete_task.go`,
`internal/adapters/outbound/kafka/publisher.go`. Omits the outbox relay hop
and the analytics fan-out (see [Domain message flow](../ddd/domain-message-flow.md)).

## Why the WES tier is two services, not one

The reference model describes Work Orchestration and Task & Labor Management
as a **Partnership** — "they evolve together; sequencing and assignment are
two halves of one optimization loop."

This platform splits them anyway. Work Planning answers *how much* work
should be on the floor and when to release it — changing when flow-balancing
policy changes. Fulfillment Execution answers *how a released unit safely
reaches completion* — changing when dispatch or claim semantics change.
Those are different reasons to change, on different cadences. So the edge
is Customer/Supplier over a Published Language, not a Partnership.

The cost of the split is real: the two must agree on `work_unit_id` as a
correlation key and on the CPT semantics that drive priority. That agreement
is the published language on both topics, and it is exactly what the
`apis/asyncapi.yaml` catalogue documents.

The *strategic* reasoning behind each pattern is on
[Context relationships](../ddd/context-relationships.md); the operational
detail (envelopes, mappings, idempotency, configuration) is on
[Integration contracts](./integration-contracts.md).
