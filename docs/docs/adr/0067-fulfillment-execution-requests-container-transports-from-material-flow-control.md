---
id: 0067-fulfillment-execution-requests-container-transports-from-material-flow-control
slug: /adr/0067-fulfillment-execution-requests-container-transports-from-material-flow-control
title: 67. Fulfillment-execution requests container transports from material-flow-control
sidebar_label: "67. Container transports from MFC"
description: "ADR 0067 — the EquipmentCommandPort gets its first two methods and a REST adapter to material-flow-control (WCS relationship 1); a task whose container must come out of automated storage waits in a new AwaitingContainer status until MFC's ContainerArrivedAtStation fact lands; transport commands leave through a command outbox, never inside a unit of work; every attempt mints a new request id; an exhausted saga publishes TaskTransportExhausted; everything behind MATERIAL_FLOW_CONTROL_MODE off|http, default off."
---

# 67. Fulfillment-execution requests container transports from material-flow-control

## Status

Accepted (2026-12-05). Plan WCS-05b (decisions D1-D12), built on branch
`feature/wcs-transport-consumer`, draft PR #357, **dark**: the mode defaults
to `off` everywhere and the cluster flip is a separate, user-gated change.
Amends [ADR-0015](./0015-wcs-equipment-anti-corruption-seam.md) by reference:
its "deliberately unimplemented port, a decision for the day a WCS
integration is scoped" is this decision; the seam, its rule (no equipment
vocabulary in Task, Package or Station) and the ACL stand. It also retires the
sentence "does not drive physical WCS/equipment directly over this API" of
`apis/openapi.yaml` (see D13). Implemented on `develop` (status updated 2026-12-18 from Proposed; see commit e61fc30).

## Context

The WCS tier (equipment-emulator, asrs-control, amr-fleet-control,
material-flow-control) is built and released. material-flow-control (MFC) is
the one door from the WES to the automation (WCS context map, relationship
1): `POST /transport-requests` with an `Idempotency-Key`, and a Kafka topic
`warehouse.material-flow-control.events` with the outcome facts. Until now
`EquipmentCommandPort` had no methods and nothing moved a container: a
REPLENISH from an AS/RS slot or a goods-to-person PICK assumed the tote was
already at the station.

MFC's contract fixes the caller's rules: a rejected request id stays
rejected, a `410 transport-request-expired` id is dead, and a transient
failure retries the same id and key.

## Decision

1. **D1, the consumed contract is pinned first.** MFC's `openapi.yaml` and
   `asyncapi.yaml` are copied (never edited) under the adapters' `testdata/`
   and registered in `contracts/pinned.json`; the client and the consumer are
   tested against them, field types and replay classes included.
2. **D2, the edge is gated `off|http`, default `off`.** `off` never calls MFC,
   starts no consumer and no dispatcher: tasks behave byte-for-byte as before.
   `permissive` is not offered, because a silent no-op on a request edge would
   strand AwaitingContainer tasks. `MATERIAL_FLOW_CONTROL_BASE_URL` (http
   or https with a host) is mandatory with `http`; boot fails loud otherwise.
3. **D3, `AwaitingContainer` is a new task `Status`**, not a flag on Pending:
   claim-next already filters by status, so the task is unclaimable until the
   container arrives. Additive on the wire (`GET /tasks` readers must tolerate
   unknown statuses). The CPT sweep treats it as open; queue depth counts it
   with Pending (both unstarted).
4. **D4, scope**: REPLENISH from an AutomatedStorage slot, goods-to-person
   PICK (with AwaitingContainer) and the RETURN of the container after the
   pick. PUTAWAY and OUTBOUND-to-dock are follow-up waves. The container id
   must be on the wire (`WorkReleased.pick.container_id`, with the pick
   station from `MATERIAL_FLOW_CONTROL_PICK_STATION`); without them a task does
   not engage the path. No silent inventory lookup was added.
5. **D5, the Task carries a transport correlation**: container id, attempt
   counter, current request id, state (None, Requested, Accepted,
   ArrivedAtStation, Completed, Failed, Rejected), refusal reason, transport
   order id. One active transport per task. It is serialized as the optional
   `transport` block of `TaskResponse`.
6. **D6, only MFC's five facts are consumed**: `TransportAccepted`,
   `TransportRejected`, `ContainerArrivedAtStation`, `TransportCompleted`,
   `TransportFailed`, on a fixed consumer group
   (`MATERIAL_FLOW_CONTROL_CONSUMER_GROUP`). Never the asrs-control or
   amr-fleet-control topics; `ContainerSentToClarification` and
   `SubsystemCapacityChanged` belong to other consumers. The CloudEvents `id`
   claim and the task mutation share one unit of work; a fact for a request id
   this service never issued is a logged skip.
7. **D7, retry policy**: each attempt mints a new id `<taskId>-attempt-<n>`
   and a new idempotency key (a rejected or expired id is never reused).
   `SUBSYSTEM_UNAVAILABLE`, `UNKNOWN_CONTAINER` and `CONTAINER_BUSY` retry with
   a new id up to `TRANSPORT_MAX_ATTEMPTS` (3) after `TRANSPORT_RETRY_BACKOFF`
   (30s, 2m, 10m, jittered); `DESTINATION_UNREACHABLE`, a 400, a 409 and a
   410 stall at once. A transient failure (5xx, 503, timeout, 408/425/429)
   retries the same id and key until `TRANSPORT_ATTEMPT_DEADLINE` (300s). The
   budget is per leg; the attempt counter keeps rising.
8. **D8, exhaustion**: a stalled saga stays AwaitingContainer with
   `transport.state = Failed` and publishes `TaskTransportExhausted` on
   `warehouse.fulfillment.events` and `.analytics` through the outbox, once.
   exception-management does **not** consume it yet (a follow-up, W0.5c). There
   is also **no operator exit** for a stalled AwaitingContainer task today (no
   task cancel or re-release use case exists); that must be decided before the
   mode is flipped to `http`.
9. **D9, the client** (`internal/adapters/outbound/materialflow`) implements
   `RequestTransport` and `CancelTransport`: no redirects, a 2xx without a
   `transport_order_id` is unavailable, every refusal is a typed error with its
   replay class, traceparent propagated, 5 s default timeout, a circuit breaker.
10. **D10, commands never run inside a unit of work.** Use cases enqueue
    `transport_commands` rows; one dispatcher goroutine drains them outside any
    transaction and applies the answer in a second unit of work. A poison row is
    quarantined without starving the others, and still publishes
    `TaskTransportExhausted`.
11. **D11, persistence** (migration 0029): task columns for the correlation and
    the `transport_commands` table; additive only. `tasks.status` is bare text,
    so the new status needs no constraint.
12. **D12, the e2e runs against the real released WCS images** (MFC,
    asrs-control, amr-fleet-control, the emulator) in CI: replenish to a
    station, replenish to a handoff, pick plus return, an unknown-container
    refusal that succeeds with attempt 2, an unreachable destination that
    exhausts, one terminal fact per request id, and the mode-off row.
13. **D13, the contracts change with the code**: `apis/asyncapi.yaml` gains
    the consumed channel and `TaskTransportExhausted` (both topics);
    `apis/openapi.yaml` replaces the "does not drive physical WCS/equipment
    directly over this API" sentence with the new boundary (the only door to the
    automation is MFC), adds `AwaitingContainer` to `TaskStatus` and the
    `transport` block.
14. **D14, rollout**: merge dark, release, pin and apply, then flip
    `MATERIAL_FLOW_CONTROL_MODE=http` in warehouse-infra's helm values
    (a rollback-switches row, user-gated).

## Consequences

- The seam is exercised for the first time; the structural rule of ADR-0015
  stays (arch-go enforces the direction).
- In production the path engages only for a pick whose `WorkReleased` carries
  a `container_id` (and with a pick station configured); REPLENISH engages
  through the use-case seam only until producers publish a container id.
- A stalled transport is visible (`transport` block, `TaskTransportExhausted`,
  the CPT-missed path) but not yet self-service: see D8.
- A DLQ replay tool for `warehouse.material-flow-control.events.dlq` does not
  exist.
- The station id is shared knowledge: the RETURN leg sends the pick station id
  as its source, which MFC accepts only because both sides know the station by
  the same id.
