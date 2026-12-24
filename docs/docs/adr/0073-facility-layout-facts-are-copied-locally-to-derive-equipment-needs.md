---
id: 0073-facility-layout-facts-are-copied-locally-to-derive-equipment-needs
slug: /adr/0073-facility-layout-facts-are-copied-locally-to-derive-equipment-needs
title: 73. Facility-layout facts are copied locally to derive equipment needs
sidebar_label: "73. Layout copy for equipment needs"
description: "ADR 0073 — a consumer of facility-layout's warehouse.facility.events keeps two local tables (aisle access profile, slot handling unit) that the creation-time derivation of ADR 0072 will read; it runs only while EQUIPMENT_REQUIREMENTS is shadow or on, applies four pinned message types, is atomic and idempotent per CloudEvents id, and ignores an occurrence older than the one it holds."
---

# 73. Facility-layout facts are copied locally to derive equipment needs

## Status

Accepted. Decided 2026-12-23. It is the consuming half of
[ADR 0072](./0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md) decision 4, and it
copies the structure of [ADR-0039](./0039-product-classification-local-copy.md) (copy table, the
processed-event claim and the write in one unit of work, a stable consumer group, the earliest offset
for a new group). The producer side is facility-layout's own ADR 0054 (the aisle access profile) and
ADR 0040 (the slot handling unit). None of those bodies is edited. Nothing in this step derives a need
or changes a claim: it only fills and exposes the copy, and it is dark behind
`EQUIPMENT_REQUIREMENTS=off`.

## Context

ADR 0072 derives what equipment a task needs from two facts that only facility-layout owns: how the
levels of an aisle are reached (its access profile) and the unit of handling a slot accepts. This
service may not call facility-layout to get them (cross-context data is an event-fed local copy), and
the derivation runs inside the creation of a task, where a synchronous call would put a sibling's
availability on the path of every released work unit.

Facts taken from the pinned producer specification
(`internal/adapters/inbound/kafka/testdata/facility-layout.asyncapi.yaml`, a byte-for-byte copy of
facility-layout's `apis/asyncapi.yaml`):

- The topic is `warehouse.facility.events`. facility-layout publishes its whole Published Language
  there: nineteen message types, keyed (and `subject`-ed) by the aggregate the event is about.
- `AisleAccessProfileDeclared` carries the FULL state of an aisle's profile (`accessClass` and/or
  `levelAccess`, both omitted when absent) and `declaredAt`. When neither field is present the profile
  was cleared. The producer states the resolution rule and says a consumer derives no requirement from
  `FLOOR`.
- `LocationSlotRegistered` carries the optional `handlingUnit`;
  `LocationSlotHandlingUnitDeclared` sets it later (last write wins per location code);
  `LocationSlotDecommissioned` retires the slot for good. The slot copy that ADR 0072 names is
  therefore buildable from the pinned contract as it stands.
- The aisle id in these events is the first four segments of a location code, the identity the domain
  rule `shared.AisleOfLocationCode` already computes, and the level key is the exact level segment of
  the code.

## Decision

1. **A copy, never a call.** Two tables fed by one consumer. `aisle_access_copy` holds one row per aisle
   that has a profile (`aisle_id`, `site_code`, `access_class`, `level_access`, `updated_at`).
   `slot_handling_unit_copy` holds one row per slot that has a handling unit (`location_code`,
   `handling_unit`, `updated_at`). Both are created by migration 0030. A missing row means "no
   requirement"; it is never an error.
2. **Four types, nothing else.** The consumer reads `warehouse.facility.events` and applies exactly
   `AisleAccessProfileDeclared`, `LocationSlotRegistered`, `LocationSlotHandlingUnitDeclared` and
   `LocationSlotDecommissioned`, dispatching on the full CloudEvents `type`. Every other type of the
   topic (the rest of the Published Language, anything added later, a `.v2` type) is ignored and its
   offset committed.
3. **What each type does.** `AisleAccessProfileDeclared` replaces the row of its aisle with exactly the
   state it carries, and deletes the row when it carries neither field. `LocationSlotHandlingUnitDeclared`
   stores the unit of its slot. `LocationSlotRegistered` stores the unit only when it carries one; a
   registration without a unit changes nothing (the unit arrives later, or never). `LocationSlotDecommissioned`
   deletes the row of its slot.
4. **An older occurrence never undoes a newer one.** The copy keeps, in `updated_at`, the instant of the
   producer's fact (`declaredAt` for a profile and for a unit declaration, `occurredAt` for a
   registration and a decommission), not the time of the write. A write or a delete is applied only when
   the stored instant is not after the incoming one; otherwise it is a no-op, not an error. An equal
   instant applies (the later delivery wins). Timestamps compare at the microsecond precision the
   database keeps, in the in-memory double as well. The producer already orders one key on one partition,
   so the guard protects against a straggler (a replay, a re-delivery under a new id), not against
   routine disorder. A delete leaves no tombstone, as decisions 1 and 3 say; the one case this does not
   cover is an older declaration arriving after the delete of a newer one, which a single partition
   cannot produce, and is accepted.
5. **Atomic and idempotent per CloudEvents id.** The processed-event claim and the copy write run in one
   unit of work (`usecases.ApplyFacilityLayoutEvent`), so a failed write rolls the claim back and the
   redelivery re-applies it; a redelivered id has no second effect. The consumer fetches, applies,
   then commits. A transient failure retries the same message with the capped backoff of the sibling
   consumers and never commits it; a message that is not a CloudEvent, or whose payload breaks the
   pinned contract, is logged at WARN and committed past. The consumer group comes from
   `FACILITY_LAYOUT_CONSUMER_GROUP`, stable and shared by the replicas, and a new group starts at the
   earliest offset so the copy receives the whole history.
6. **Tolerant of additions, strict about shape.** A class or unit is any token of uppercase letters,
   digits and underscores starting with a letter (`FLOOR`, `STEP`, `LIFT_LOW`, `LIFT_HIGH`, `VNA`,
   `EACH`, `CASE`, `PALLET` today). A value added later is stored as it comes, and the derivation of ADR 0072
   decides what it means; a value that is not a token is invalid. A level key must be `[A-Z0-9]+` and at
   most 64 levels may be named, the producer's own bounds. A missing identity or instant is invalid;
   unknown members of `data` are ignored. Null and empty are read as absent, because the producer omits
   absent fields.
7. **Inert unless the policy says so.** The consumer exists only while `EQUIPMENT_REQUIREMENTS` is
   `shadow` or `on`. With `off` (the default and the unset value) nothing is built: no consumer, no store,
   no read side, no database access for it, and the shutdown plan and the loop-death watch are exactly
   what they were. `FACILITY_LAYOUT_CONSUMER_GROUP` is required, and a boot error naming it, only while
   the mode is `shadow` or `on`; with `off` it is unused. `shadow` runs the consumer so the copy is warm
   before `on`, as ADR 0072 decision 2 requires. A storage without Postgres is a boot error once the
   consumer is enabled: there is no in-memory copy at runtime.
8. **Two read ports, no deriver yet.** `ports.AisleAccessLookup` returns the profile of an aisle as the
   domain's `equipmentneed.AisleProfile` and `ports.SlotHandlingUnitLookup` returns the unit of a slot.
   Both distinguish a miss (`ok == false`, nil error: no requirement) from a storage failure (an error:
   the creation fails and the `WorkReleased` is retried, ADR 0072 decision 4). The derivation that reads
   them at creation is a later step; this one adds the ports, their adapters and nothing that calls
   them.
9. **The contract is pinned, and the pin is tested.** The producer's AsyncAPI is registered in
   `contracts/pinned.json` and compared with the producer's `develop` by the pinned-contract gate.
   Contract tests decode the producer's own examples, every documented class and unit, the envelope
   attributes, unknown additive members and every other documented type (which must be skipped without
   error) through the real consumer. This service's own `apis/asyncapi.yaml` documents the consumed
   channel and its four messages, tagged as consumed.

## Consequences

- **Warm-up.** Until the consumer has replayed the topic, the copy is empty and a derivation would see
  "no requirement". ADR 0072's rollout (`shadow` first, then `on`) is what makes the copy warm before
  anything depends on it; this ADR adds no readiness gate.
- **Rows are not removed by aisle.** Only profile and slot events are consumed. An aisle that is
  decommissioned keeps its row until a profile declaration clears it; the row is one small record per
  aisle and pruning by aisle events is left to a later decision. A slot's row goes with its
  decommissioning.
- **A slot registered with no unit has no row,** which the derivation reads as "not a pallet slot".
- **Producer coupling.** The consumed shape is the producer's own and is pinned byte for byte; a producer
  change that is not additive turns the pinned-contract gate red here before it reaches a deployment.
  The producer has since dropped its `x-no-consumer-reason` on the profile message (it names this
  consumer now), and the pin was refreshed to that spec.
- **The refreshed REST pin.** facility-layout's OpenAPI document, which this repository also pins for the
  work-center check of [ADR-0024](./0024-station-location-code-and-workcenter-role-check.md), gained the
  access-profile route in the same producer change. The copy was refreshed to keep the gate green (a
  purely additive diff); that client calls nothing new.
- **Not decided here.** Deriving a need from the copy, shadow metrics, the site gate at creation, the
  equipment (grants) copy, and any use of the other facility-layout events.
