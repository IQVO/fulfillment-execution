---
id: 0079-a-task-waiting-for-equipment-nobody-holds-is-reported-once-by-a-sweep
slug: /adr/0079-a-task-waiting-for-equipment-nobody-holds-is-reported-once-by-a-sweep
title: 79. A task waiting for equipment nobody holds is reported once by a sweep
sidebar_label: "79. Equipment wait sweep"
description: "ADR 0079 — a CronJob-driven sweep (POST /equipment-wait-sweeps, SweepEquipmentWaits) finds Pending tasks whose equipment needs no usable active session at their site can meet, once they have been seen that way for a grace period, and publishes TaskWaitingForEquipment once per wait episode on both topics; the episode is two nullable task columns (migration 0034) cleared by a claim, a release and a lease expiry; the sweep locks one task at a time in ascending id, never two; off is a no-op, shadow only counts; the union of grants is a stated limit; no consumer acts on it yet."
---

# 79. A task waiting for equipment nobody holds is reported once by a sweep

## Status

Accepted. Decided 2026-12-26. It is the stall half of
[ADR 0072](./0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md) decision 9 and the last
piece of the equipment rule: the claim refuses
([ADR 0072](./0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md)), the lease is released
([ADR 0076](./0076-a-lease-is-released-when-the-equipment-it-needs-goes-away.md)), and this ADR makes the
third state, a Pending task nobody can claim, a published fact. It is dark behind
`EQUIPMENT_REQUIREMENTS=off`: nothing is built, and the route answers like a no-op. None of those bodies is
edited.

## Context

A PICK, REPLENISH, RELOCATE or BREAK_CASE task created with `EQUIPMENT_REQUIREMENTS=on` may carry needs such
as `access:LIFT_HIGH` or `hu:pallet`. When no person at the task's site is signed on to a unit that grants
them, the task sits Pending: every claim answers `409 equipment-required` or skips it, and nothing says why
the order is late. The CPT-missed sweep ([ADR 0025](./0025-cpt-missed-sweep-and-package-manifested.md)) does tell order-management
that the order is late, and it keeps doing so on every pass; it does not say that the cause is a missing
truck. ADR 0072 decision 9 and its fifth correction require that a stall is a fact, not a recorded limit.

What the code looks like at this step, checked against `develop`:

- The sweeps are REST-triggered and scheduled by Helm CronJobs that run `cmd/sweep`, which POSTs the route of
  this release's own Service with a fresh `Idempotency-Key` per pass (`ExpireLeases`, `SweepCPTMisses`).
  `cmd/sweep` knows no route: the chart gives it the URL.
- A task has no creation time and no "Pending since" time. `claimed_at` is the last claim, `cpt` is a
  deadline. Nothing stored says how long a task has been waiting.
- `FindById` takes the row lock (`FOR UPDATE`) and holds it to the end of the unit of work. `SaveClaim` is a
  compare-and-set `UPDATE` on the row and so waits behind that lock.
- The equipment copy ([ADR 0074](./0074-equipment-sessions-and-unit-status-are-copied-locally-to-grant-station-capabilities.md))
  keeps a unit row with its `site` and a session row with its capabilities, so the grants usable at a site
  can be read without leaving the service. A unit with no status row is usable.
- A saved aggregate rewrites the whole row (`Save` is an upsert of every column), and `SaveClaim` rewrites only
  the claim columns.

## Decision

1. **The fact.** `TaskWaitingForEquipment` carries `task_id`, `task_type`, `site_id`,
   `missing_capabilities` (sorted, never empty), `cpt` (optional, omitted when the task has none) and
   `reported_at`. It is raised through the transactional outbox on BOTH topics from one domain event:
   `warehouse.fulfillment.events` and `warehouse.fulfillment.analytics`, type
   `com.warehouse.wes.fulfillment-execution.task.TaskWaitingForEquipment`, dataschema
   `urn:warehouse:fulfillment-execution:events:TaskWaitingForEquipment:v1` (`analytics` on the second topic),
   keyed by the task id. The domain event carries every field, so the encoder reads nothing and takes no lock.
   A fitness test requires the event on both topics and in the AsyncAPI document; it extends the one that
   covers `TaskLeaseReleased` to this event and is not retroactive for the events that predate them.
2. **Which tasks.** A task is reported when all of these hold, read again under its row lock:
   it is Pending (not Claimed, not Completed, not AwaitingContainer: the transport saga owns that one); it
   needs at least one capability in the equipment namespaces (`access:`, `hu:`, `equip:`); it is subject to the
   equipment policy by the same site rule the claim applies (a task whose site cannot be determined is never
   subject); it has not been reported in this episode; it has been seen waiting for at least the grace
   period (decision 4); and its needs are NOT covered. `missing_capabilities` is the task's equipment needs
   minus the union of the capabilities of every usable active session at the task's site.
3. **Coverage.** The union is read from the equipment copy as one read per site per pass (and again, fresh,
   for each task the pass writes, under its lock): the capabilities of the sessions that are open at the
   instant of the pass, whose unit's `site` is the task's site (the site is the unit's; a session records none)
   and whose unit is usable (`AVAILABLE` or `IN_USE`, the one definition, `ports.EquipmentStatusGrants`, that
   the claim and the release use). A sign-on writes the unit row in the same unit of work as the session, so a
   session whose unit has no row cannot be placed at a site and is not counted. A session with no station still
   counts: the union answers whether the site holds the equipment at all, not whether some station can claim.
   Registered station capabilities are not part of the union: a station has no site and no grant, so a site
   whose only equipment is a station registered with `access:LIFT_HIGH` looks uncovered to the sweep (a known
   limit, see the consequences; a claim by that station still works and ends the episode).
4. **Grace, and why it is observed.** A task has no Pending-since time, and adding one would touch the
   creation, the expiry, the release and the transport paths for one use. Instead the sweep stamps
   `equipment_wait_since` the first time it finds a task uncovered, and reports once a later pass finds it
   still uncovered `EQUIPMENT_WAIT_GRACE` after that stamp (default five minutes, a Go duration, a chart value).
   So a task is reported between one grace and one grace plus one sweep period after the equipment went
   missing, never earlier than the grace, and a task covered again before the grace has run out has its stamp
   cleared (an unreported task found covered clears it), so a flap restarts the clock. The cost is one extra
   write per newly waiting task; the benefit is a rule that needs no new write path elsewhere.
5. **One wait episode, two columns.** Migration 0034 adds `tasks.equipment_wait_since` and
   `tasks.equipment_wait_reported_at`, both nullable timestamps, null for every existing row. The episode ends,
   and both columns are cleared, when the task stops being Pending: `SaveClaim` (the compare-and-set claim, in
   the same statement), `Task.Claim`, `Task.ReleaseLease` and `ExpireLeaseIfDue` clear them in the domain, so
   the next return to Pending is a new episode and may be reported again. A task that stays Pending is
   reported once, even if it is covered and uncovered again meanwhile: the episode is the task's stay in
   Pending, not the equipment's state. The sweep never clears `equipment_wait_reported_at`.
6. **Locks, owned by the sweep.** The sweep reads its candidates without a lock (id order, keyset pages) and
   then handles each task in its OWN unit of work: `FindById` (the row lock), re-check of every condition of
   decision 2 against the locked task and a fresh coverage read, stamp or report, save and publish, commit.
   Locks are taken one at a time, in ascending task id, and never two are held: the previous commit released
   its lock before the next is asked for (ADR 0076 decision 4: a path that locks several tasks takes them in
   ascending id; this one never needs several). A guard asserts it in the tests. The number of tasks written in
   one pass (stamps and reports) is bounded (100 by default), so a large backlog is worked off over several
   passes and a pass cannot hold the pool.
7. **Races.** A claim at the same moment: whoever commits first wins. The sweep's lock makes the claim's
   `UPDATE` wait; if the sweep commits first, the report stands and the claim (which still matches, the task
   is Pending) then clears the columns and the person gets the task; if the claim commits first the locked
   re-read finds the task Claimed and nothing is reported. A redelivered or repeated pass finds
   `equipment_wait_reported_at` set (the candidate read excludes it and the locked re-check refuses it): no
   second event, and the route's `Idempotency-Key` replays a stored answer for the same key. A need that
   becomes met between the read and the save is caught by the locked re-check with a fresh coverage read: it
   reports nothing and, if a stamp exists, clears it. A path that saves a whole aggregate it read before the
   sweep wrote (for example a stale read-modify-write elsewhere) could overwrite the columns; the worst result
   is one repeated fact in a later episode, never a lost claim.
8. **The route.** `POST /equipment-wait-sweeps`, a noun POST like `POST /cpt-miss-sweeps`
   ([ADR 0037](./0037-sweeps-scheduled-by-cronjob-default-on.md) style), behind the repo's `Idempotency-Key`
   middleware like every POST (REST guideline; `cmd/sweep` sends one key per pass and reuses it across its
   retries). It reads no body and answers `200` with `reported`, the number of tasks reported by this pass.
   Under `off` nothing is built and the handler answers `200` with `reported` 0 without reading anything,
   so a CronJob that is on by default stays green.
9. **The rollout gate.** `EQUIPMENT_REQUIREMENTS=off` builds nothing. `shadow` computes the same candidates
   and coverage, writes nothing (no stamp, no report) and, for each task that is uncovered now, counts
   `fulfillment.equipment.waits_would_report` (attribute `task.type`) and logs at DEBUG with every external
   value passed through `logSafe`; with nothing stored, the grace cannot apply, so every pass counts every
   task that is uncovered at that moment. A failure of that computation under `shadow` is a WARN and the pass
   answers 200 with 0. `on` stamps and reports and counts `fulfillment.equipment.waits_reported`. Under `on` a
   failed coverage read fails the pass (HTTP 500, the Job retries and the next tick runs again): reporting a
   stall on a failed read would be a false fact, unlike the claim, which stays closed for equipment work.
   No site, task, unit or station id is a metric attribute.
10. **The schedule.** `sweeps.equipmentWaits` in the chart: a CronJob every five minutes
    (`*/5 * * * *`), on by default like its siblings (`sweeps.enabled` is the master switch; `enabled` and
    `schedule` per job), the same fail-fast entrypoint, retry budget and `concurrencyPolicy: Forbid`.
    `config.equipmentWaitGrace` (`300s`) renders `EQUIPMENT_WAIT_GRACE`; a value that is not a positive Go
    duration refuses start, like the other duration variables. `cmd/sweep` is unchanged: it POSTs whatever URL
    the chart gives it.
11. **Reads added.** `TaskRepo.FindEquipmentWaitCandidates(after, limit)`: Pending tasks with an equipment
    need and no report, ascending id from `after`, in the in-memory and the Postgres adapter and in the one
    contract suite both pass; and `ports.EquipmentSiteGrants.GrantsAtSite(site, at)` on the equipment copy,
    the same two adapters and the same contract suite (a unit with no row is usable, an ended session and an
    unusable unit grant nothing, another site's session is not counted).
12. **No consumer acts on it yet.** `TaskWaitingForEquipment` carries `x-no-consumer-reason` in the AsyncAPI
    document: exception-management is the intended consumer once it handles equipment stalls, and until then
    the fact reaches this service's analytics projector only. The rule that a stall is published is met; that
    someone acts on it is not claimed.

## Consequences

- Between one grace and one grace plus a sweep period (ten minutes by default) after the last person with the
  right unit signs off, the stall is a fact on the bus with the missing capabilities. Before that it is
  invisible to this sweep, by design (a unit changing hands is not a stall).
- **Union coverage, a known limit.** The union can hide the case "one truck holds `access:LIFT_HIGH`, another
  only `hu:pallet`, and no single station holds both": every need is covered by someone and the task is not
  reported, although nobody can claim it. Unit types grant complete sets in practice, and the CPT-missed event
  still re-fires every pass for the late order. A per-person check would need the occupants of every station,
  which this service does not copy; it is left out.
- **Observed grace.** A restart of the sweep schedule, a skipped Job or a slow pass lengthens the delay
  before the report; it never shortens it below the grace.
- **A reported task that is covered again and never claimed** (for example nobody pulls that task type) stays
  reported; there is no "no longer waiting" fact. The next fact for the task is the next episode's.
- **Shadow is coarse.** Its counter repeats per pass for a task that stays uncovered, because nothing is stored
  under `shadow`. It answers "how many tasks would `on` consider stalled right now", not "how many reports".
- Tasks created before `on` carry no equipment needs and are never reported (legacy by design, ADR 0072
  decision 3).
- Two columns on the hottest table, both null for almost every row; the candidate read is bounded by the
  number of Pending tasks with an equipment need, and a pass writes at most its batch size.
- The contract changes: a new event on both topics (additive), a new route (additive). The consumers that pin
  `apis/openapi.yaml` or `apis/asyncapi.yaml` refresh their copies after this merges; this service's own
  pinned copy of its AsyncAPI document is refreshed by a chore change after the merge.
