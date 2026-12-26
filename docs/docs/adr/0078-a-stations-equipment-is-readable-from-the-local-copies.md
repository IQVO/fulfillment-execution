---
id: 0078-a-stations-equipment-is-readable-from-the-local-copies
slug: /adr/0078-a-stations-equipment-is-readable-from-the-local-copies
title: 78. A station's equipment is readable from the local copies
sidebar_label: "78. Station equipment read"
description: "ADR 0078 — GET /stations/{stationId}/equipment answers, from the local equipment copy only, which units the station's occupant signed on to, which of them grant capabilities and the equipment capabilities the claim would match against; REST only, level L1, no-store, policy off reads nothing."
---

# 78. A station's equipment is readable from the local copies

## Status

Accepted. Decided 2026-12-26. It is the read side of
[ADR 0072](./0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md) (the effective capabilities
of a station) over the copy of
[ADR 0074](./0074-equipment-sessions-and-unit-status-are-copied-locally-to-grant-station-capabilities.md).
None of those bodies is edited. It adds one read; it changes no claim, publishes nothing and mutates nothing.

## Context

Whether a person at a station can claim a task that needs a reach truck depends on a state: which units they
signed on to, whether those units are usable, and what the union with the station's registered capabilities
comes to. Today that state is only observable by claiming, and a claim refused with `equipment-required`
(ADR 0072 decision 6) is a poor way to wait for a sign-on event to be applied: it is a command that can
change state, and a client or a journey test that only wants to know "has the sign-on arrived" has to
issue it. The floor client and the end-to-end journey both need to wait on a state, not on a claim.

What the code looks like at this step, checked against `develop`:

- The claim's union lives in one place, `claimer.effectiveWithGrants`: the registered capabilities of the
  station plus `GrantsFor(station, occupant, now)` of its current occupant, a failed read adding nothing.
  `ClaimNext` and `FormWorkBatch` both reach it through `equipmentFor`.
- The copy keeps one row per session (station, associate, the capabilities snapshot, start and end) and one
  per unit (status and version). It does NOT keep the unit's equipment type: the sign-on carries it, the
  decoder does not read it, and no column holds it.
- There is no read that lists the sessions of an occupant at a station; the existing reads answer a set of
  capabilities, the stations of a unit and the station of a session.
- Reads in this repo are plain `GET` routes behind the same router, with a 404 problem for an unknown
  resource, and the router and the OpenAPI document must match one to one.

## Decision

1. **One read, REST only, level L1.** `GET /stations/{stationId}/equipment`. It is not an MCP tool and not an
   A2A skill: the tool registry golden and the skill list are untouched, so no agent can reach it and no
   authority level beyond L1 (read) is involved. The route is not keyed (a `GET`).
2. **Local copies only.** The read uses the stations repository (for the occupant and the registered
   capabilities, and the 404) and the equipment copy through two ports: `ports.EquipmentGrants`, the very
   read the claim uses, and a new `ports.EquipmentActiveSessions` that lists the sessions active for an
   occupant at a station at an instant. It calls no sibling context, publishes nothing, writes nothing and
   takes no lock. It is a separate small port, not a method on `ports.EquipmentCopy` (the write side) or on
   `ports.EquipmentSessions` (the lease release's reads), so no existing adapter or double changes; the
   Postgres store and the in-memory store implement it and pass it in the one contract suite both pass.
3. **The answer.** `stationId`; `occupantId` (the opaque id of the person checked in, omitted when nobody
   is); `policy` (`off`, `shadow` or `on`, as configured); `registered`, the sessions the occupant has open
   at this station now, each with `sessionId`, `unitId` and `startedAt`; `granted`, for each of those whose
   unit is usable, `sessionId`, `unitId` and its `capabilities`; and `effective`, the equipment capabilities
   (`access:`, `hu:`, `equip:` only, sorted) of the union the claim matches against. A session that was
   signed off, belongs to another occupant of the same station or is at another station appears nowhere.
   A session whose unit is not usable (anything but AVAILABLE or IN_USE, decided by the one function
   `ports.EquipmentStatusGrants`) is `registered` but not `granted`.
4. **The type of a unit is not in the answer.** The brief for this read asked for the unit's type code "when
   the copy knows it". The copy does not know it (see Context), so the field does not exist: an optional
   member that is never present would be a promise. Keeping the type needs a column, the decoder reading
   `type_code` and a migration; that is a separate change, and adding the member then is additive.
5. **The same function as the claim, not a second implementation.** `effective` is computed by
   `claimer.effectiveWithGrants` (through `equipmentFor`), the function `ClaimNext` and `FormWorkBatch`
   run, and only filtered to the three equipment namespaces afterwards. A test builds the claim's view and
   the read over the same copy and holds the two sets equal, including a station whose registered
   capabilities contain an equipment value.
6. **The policy gate.** `off` (the default): the answer is `200` with `policy: off` and empty lists; the
   copy is not read at all, which a test proves with a grants adapter and a session reader that panic when
   called. The station is still read, for the 404 and the occupant. `on`: exactly what the claim matches
   against. `shadow`: the claim matches against the registered capabilities only (it measures, ADR 0072
   decision 4); the read shows what `on` would use, because showing less would make the mode that exists to
   preview the flip useless for this read. The per-site allow-list is a per-task rule and the read has no
   task, so it is not applied.
7. **An unreadable copy is an error, not a smaller answer.** The claim fails open for legacy work when the
   grants read fails (registered capabilities only), because a copy outage must not stop legacy work. A read
   that is observed by a person or a test must not do that: an answer that omits grants it could not read
   would say "nothing is granted". A failed grants read or session read answers `500 internal-error`.
8. **An unknown station is the existing `404 station-not-found`.** No new problem type.
9. **A live read is not cached.** The answer carries `Cache-Control: no-store`: it changes when an event is
   applied and a stale copy of it defeats the purpose of waiting on it.
10. **Opaque ids only.** The occupant, session and unit ids are the opaque ids the copy already holds; the
    answer carries no name, no licence, no free text. There is no authentication on this route, like every
    route of this service (ADR 0022).
11. **No state of its own.** There is no table, no event, no metric label and no configuration variable
    added. The route exists in every mode; it is the answer that depends on the mode.

## Consequences

- A client or a journey test can wait on `effective` containing `access:LIFT_HIGH` instead of retrying a claim
  until it stops being refused; the read and the claim disagree only when an event is applied between the two
  calls.
- Under `shadow` the read shows grants the claim does not yet use. A person comparing the two in that mode
  must know it; the runbook says so.
- The read has no unit type until the copy keeps it; a client that wants to label a unit by type cannot do so
  from this route yet.
- Consumers of `apis/openapi.yaml` that pin it (the pinned-contract gate compares bytes) must refresh their
  copy after the merge; the change is additive.
