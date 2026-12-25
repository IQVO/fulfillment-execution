---
id: 0074-equipment-sessions-and-unit-status-are-copied-locally-to-grant-station-capabilities
slug: /adr/0074-equipment-sessions-and-unit-status-are-copied-locally-to-grant-station-capabilities
title: 74. Equipment sessions and unit status are copied locally to grant station capabilities
sidebar_label: "74. Equipment copy for grants"
description: "ADR 0074 — a consumer of equipment-management's warehouse.equipment-management.events keeps two local tables (unit status with its version, sessions keyed by session id) that implement ports.EquipmentGrants for the claim rule of ADR 0072; it applies exactly three pinned types, takes the producer's own names, validates the capability grammar itself, is atomic and idempotent per CloudEvents id, keeps the highest unit version, and exists only while EQUIPMENT_REQUIREMENTS is shadow or on."
---

# 74. Equipment sessions and unit status are copied locally to grant station capabilities

## Status

Accepted. Decided 2026-12-25. It is the consuming half of
[ADR 0072](./0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md) decisions 4 and 6, and it
follows [ADR 0073](./0073-facility-layout-facts-are-copied-locally-to-derive-equipment-needs.md) step by
step (copy tables, the processed-event claim and the write in one unit of work, a stable consumer group, the
earliest offset for a new group, the full CloudEvents type only). The producer side is equipment-management's
own ADR 0006 and ADR 0011 and its AsyncAPI document, pinned here byte for byte. None of those bodies is
edited. It is dark behind `EQUIPMENT_REQUIREMENTS=off`: merging it changes nothing until an operator flips
the mode.

## Context

ADR 0072 matches a task's equipment needs, at claim, against the station's registered capabilities plus the
capabilities granted by the equipment its CURRENT OCCUPANT signed on to. The claim path reads that through
one port, `ports.EquipmentGrants.GrantsFor(station, occupant, at)`, and until now nothing implemented it. This
service may not call equipment-management (cross-context data is an event-fed local copy), and a claim must
not wait for a sibling's availability.

The design that preceded the producer asked for events it wished to receive. The producer now exists, and
its pinned specification is the truth. What it publishes, and where that differs from the ask:

- The topic is `warehouse.equipment-management.events` and carries six types, keyed (and `subject`-ed) by the
  unit id (the type code for a type event). The three this copy needs are `EquipmentSignedOn` and
  `EquipmentSignedOff` (entity `session`) and `EquipmentAvailabilityChanged` (entity `equipmentunit`).
- Names are snake_case and differ from the ask: `capabilities` (not grants), `version` (not revision),
  `site` (not site id), `started_at` and `ended_at` (not signed-on and signed-off instants), `unit_status`
  and `status`. Every unit-scoped event carries the `version` of the UNIT and its status after the command.
- `EquipmentSignedOn` carries a SNAPSHOT of the capabilities the unit held at that moment, the optional
  `station_id` the person signed on at, the opaque `associate_id` and a fresh `session_id`.
  `EquipmentSignedOff` carries the same ids, `ended_at` and a `reason_code`, and the producer publishes it
  for EVERY end of a session (the operator, a supervisor, the session cap, a licence revoked or expired, a unit
  taken out of service), so a consumer never infers a sign-off from a status change.
- The events of one command share the unit `version`: a sign-on raises `EquipmentSignedOn` and then
  `EquipmentAvailabilityChanged` (`IN_USE`) at the same version, a sign-off raises `EquipmentSignedOff` and
  then `EquipmentAvailabilityChanged`. The producer's ordering contract says: dedupe on the CloudEvents `id`,
  keep the highest `version` per `unit_id`, treat an equal version as a duplicate-safe fact, treat a unit
  never announced as unknown, compare codes exactly as published. A parked event an operator re-arms can
  arrive after newer events of its unit.
- The capability vocabulary belongs to process-path-management (its ADR 0047), and the producer follows it.
  A grant is `access:<CLASS>` with one upper-case class of 1 to 40 letters and underscores (`access:LIFT_HIGH`),
  or `hu:<unit>` or `equip:<type code>` in lower case, 1 to 40 characters of a-z, 0-9 and hyphen
  (`hu:pallet`, `equip:reach-truck`). That is the very string this service derives as a need from
  facility-layout's class token ([ADR 0073](./0073-facility-layout-facts-are-copied-locally-to-derive-equipment-needs.md)
  decision 6), so a published grant satisfies a derived need by exact match. The producer's AsyncAPI states
  the grammar in the descriptions and pins no pattern on `capabilities` (its schema gate cannot add one); the
  producer enforces it.

## Decision

1. **A copy, never a call.** Two tables, both created by migration 0031. `equipment_unit_copy` holds one
   row per unit that has been heard of (`unit_id`, `site`, `status`, `version`, `updated_at`).
   `equipment_session_copy` holds one row per session (`session_id`, `unit_id`, `station_id` (null when the
   person signed on without one), `associate_id`, `capabilities`, `started_at`, `ended_at` (null while the
   session is open)), with a partial index on `station_id` for the open sessions. Opaque ids and codes
   only: no name, no licence, no free text. `adapters/outbound/equipmentcopy` has a Postgres store and an
   in-memory double that pass ONE contract suite, and implements `ports.EquipmentGrants` as ADR 0072
   decision 12 defined it.
2. **Three types, nothing else.** The consumer applies exactly the three full CloudEvents types above,
   spelled as the pinned spec spells them, and ignores and commits past every other type: the other three the
   producer publishes (`EquipmentTypeDefined`, `EquipmentUnitRegistered`, `PreUseInspectionRecorded`) and
   anything added later, a `.v2` type included.
3. **No copy of the equipment type, and no registration event.** `EquipmentSignedOn` carries the capability
   snapshot, so the grants of a session are known without the type, and a later change of the type correctly
   changes nothing for a session already open. `EquipmentUnitRegistered` would add only an initial status; a
   unit with no status row is usable (decision 6), and a unit that holds a session has had its status
   published by that session's own events. `PreUseInspectionRecorded` that fails an inspection is followed by
   `EquipmentAvailabilityChanged` at the same version, which this copy applies. The producer's
   `x-no-consumer-reason` on the three consumed messages names this service as the intended consumer.
4. **What each type does.** `EquipmentSignedOn` stores the session (open, with its capabilities, station and
   occupant) and the unit's status and version it carries. `EquipmentSignedOff` ends the session at
   `ended_at` and stores the unit's status and version it carries. `EquipmentAvailabilityChanged` stores the
   unit's status and version. A session is never deleted by an event.
5. **Rows are keyed by session id.** A person signing on to the same unit tomorrow gets a new `session_id`,
   which is a new row, never a replay of yesterday's. A sign-off finds its session by id, never by unit and
   associate. A sign-off that arrives before its sign-on (a parked event re-armed late) leaves an ended
   placeholder with no capabilities; the sign-on that follows fills in the capabilities and the start and
   never reopens it. A session that has ended keeps its first `ended_at`.
6. **The unit status is guarded by the producer's `version`.** A status is stored only when its `version` is
   not lower than the stored one: a lower version (an old event re-armed) is ignored, a higher one replaces
   the row, and an equal one applies again, because the events of one command share their version and each
   carries the same status after that command, so applying one after another is a no-op. A unit with NO status
   row is usable: a sign-on that this service never saw a status for implies equipment-management accepted
   it, and silence is not evidence of a problem. The producer's `version` is never compared with the
   envelope time.
7. **What `GrantsFor` returns.** The union of the capabilities of every session of the given occupant at the
   given station that is active at the instant `at` (`started_at <= at < ended_at`, an open session has no
   end) AND whose unit status is `AVAILABLE` or `IN_USE` (or whose unit has no status row). Every other
   status (`AWAITING_INSPECTION`, `OUT_OF_SERVICE`, `CHARGING`, a value added later) grants nothing. The
   occupant match is the safety property: a session left open by one person grants nothing to another who
   checks in at the same station, because check-in and check-out publish no event. An occupant with no
   session gets an empty set and no error; a failure to read is an error, which the claim answers by
   falling back to the registered capabilities (ADR 0072 decision 6).
8. **The decoder validates the capability grammar; nothing is translated.** A capability is stored exactly as
   published, and there is no mapping between the producer's vocabulary and this context's: they are the
   vocabulary owner's one. Because the spec pins no pattern, the decoder checks the grammar itself, per
   namespace: `access:` followed by one upper-case class (a letter, then letters and underscores, at most 40
   characters), `hu:` and `equip:` followed by 1 to 40 of a-z, 0-9 and hyphen. A capability outside it (an
   access class in lower case or with a hyphen or a digit, an upper-case `hu:` value, an unknown namespace,
   an over-long value, a value that is not a string) makes the whole message invalid (decision 9): it is
   logged at WARN and committed past, never partly applied and never fatal. This is the one place this
   context names the producer's vocabulary, so no equipment-management term reaches the claim, the task or
   the station. A contract test holds the pinned spec to the two facts the decoder relies on: it pins no
   pattern (a producer that adds one must be reviewed against the decoder) and its descriptions still state
   the grammar.
9. **Atomic, idempotent, tolerant.** The processed-event claim and the writes of one message run in one unit
   of work (`usecases.ApplyEquipmentEvent`): a failed write rolls the claim back, the redelivery re-applies
   it, and a redelivered CloudEvents id has no second effect. The sign-on writes the session and the status in
   that one unit. A transient failure retries the same message with the capped backoff of the sibling
   consumers; a message that is not a CloudEvent, or one of the three types whose payload breaks the pinned
   contract (a missing id, associate, site, instant or capabilities, a capability outside the pattern, a
   version below 1), is logged at WARN and committed past, never retried and never fatal. Unknown members of
   `data` are ignored; a status token the producer adds later is stored and grants nothing.
10. **Inert unless the policy says so.** The consumer exists only while `EQUIPMENT_REQUIREMENTS` is `shadow`
    or `on`. `EQUIPMENT_CONSUMER_GROUP` is a stable group shared by the replicas, required (a boot error
    naming it) in those modes and unused in `off`; a new group starts at the earliest offset so the copy sees
    the whole history. In `shadow` and `on` the composition root builds
    `usecases.EquipmentClaims{Policy, Grants, Observer}` over this copy and sets it on `ClaimNext` and
    `FormWorkBatch`, so ADR 0072's claim rule now has its data: `shadow` counts what `on` would refuse and
    changes no answer, `on` refuses with `409 equipment-required`. In `off` nothing is built, no copy is
    read and the answers are those of before, which a test proves with a grants adapter that panics when
    called. A storage without Postgres is a boot error once the consumer is enabled.
11. **Lag is a retryable answer.** A claim made just after a sign-on may be refused until the event is
    applied. The refusal is RETRYABLE (ADR 0072 decision 7): nothing is committed and the same request under
    the same key succeeds once the event lands.
12. **The contract is pinned, and the pin is tested.** The producer's AsyncAPI is registered in
    `contracts/pinned.json` and compared with the producer's `develop` by the pinned-contract gate. Contract
    tests decode the producer's own examples into the use case input, check the documented type strings, the
    envelope attributes, unknown additive members and every other documented type through the real consumer.
    This service's own `apis/asyncapi.yaml` documents the consumed channel and its three messages, tagged as
    consumed; its self-pin copy is left at develop's version and refreshed after the merge.

## Consequences

- **Warm-up.** Until the consumer has replayed the topic, the copy is empty and an occupant holds nothing, so
  in `on` equipment work is refused until the sign-ons are applied. ADR 0072's rollout (`shadow` first, wait
  for the group's lag to reach 0, then `on`) is what makes the copy warm; this ADR adds no readiness gate.
  Sessions already open before the first deploy are in the history and are replayed with it.
- **Rows are not pruned.** Sessions and units accumulate, a few rows per person per day. The partial index
  covers the open sessions; the read filters one station and one occupant, so the ended rows add little.
  Pruning by age is a later decision.
- **A status never overrides a session.** Ending a session is the sign-off's work, not the status's: the
  producer publishes a sign-off for every cause, including a unit taken out of service, so a status that is not
  usable hides the grants of its unit's sessions without ending them, and a later usable status restores them
  only for sessions that were not ended.
- **Coupling.** The consumed shape is the producer's own and pinned byte for byte; a producer change that is
  not additive turns the pinned-contract gate red here before it reaches a deployment. The capability grammar
  is stated in words by the producer and checked by this decoder (decision 8), so a producer that widens it
  in prose makes this consumer skip the messages that use the new shape until the decoder is changed; the
  contract test on the descriptions is the signal.
- **Not decided here.** Releasing the leases a unit's sign-off or removal leaves behind, the stall fact for a
  task nobody can serve, a read of a station's effective capabilities, and any use of the other three types.
