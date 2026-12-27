---
id: 0076-a-lease-is-released-when-the-equipment-it-needs-goes-away
slug: /adr/0076-a-lease-is-released-when-the-equipment-it-needs-goes-away
title: 75. A lease is released when the equipment it needs goes away
sidebar_label: "75. Lease release on equipment loss"
description: "ADR 0076 — when a sign-off ends a session or a unit leaves service, in the same unit of work as the equipment copy write, every task leased at the affected station whose equipment needs are no longer held there returns to the pool (TaskLeaseReleased on both topics, TaskAvailable, and the work-batch detach); the release locks its tasks in ascending id under its own guard, is idempotent by state, counts only under shadow, and has no consumer yet."
---

# 76. A lease is released when the equipment it needs goes away

## Status

Accepted. Decided 2026-12-25. Decision 5 changed 2026-12-26 (see its note): the deadlock window with
`CompleteTask` is closed. It is the release half of
[ADR 0072](./0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md) decisions 8 and 9
(`Task.ReleaseLease` and the `TaskLeaseReleased` fact), and it hangs off the equipment copy of
[ADR 0074](./0074-equipment-sessions-and-unit-status-are-copied-locally-to-grant-station-capabilities.md).
It is dark behind `EQUIPMENT_REQUIREMENTS=off`: nothing is built until an operator flips the mode, and
under `shadow` it only counts. None of those bodies is edited. The stall sweep (`TaskWaitingForEquipment`)
and the station read model are separate changes and are not part of this one.

## Context

A task that needs `access:LIFT_HIGH` is claimed by a station whose occupant signed on to a unit granting it.
The lease then lives as long as the floor client renews it, and the floor client renews it for as long as its
page is open, so the expiry of [ADR 0003](./0003-lease-based-at-most-once-claiming.md) never fires on a live page. So when the unit
is taken out of service, or the person signs off, the lease would stay and the task would sit with a person
who can no longer do it. The claim rule of ADR 0072 only protects the moment of the claim; something has to
undo the claim when what justified it goes away.

What the code looks like at this step, checked against `develop`:

- `Task.ReleaseLease(stationId, now)` already exists (ADR 0072 decision 8). It returns a Claimed task to
  Pending when the lease is the named station's and still active, refuses an expired lease (the sweep frees
  it), another station's lease and a task that is not Claimed, and changes nothing when it refuses.
- `ExpireLeases.detachBatchMember` is the one place that keeps a work batch in step with a task that returns to
  the pool: the member is detached and the batch abandoned (`WorkBatchAbandoned`) when no member remains.
- `ApplyEquipmentEvent` writes the copy in one unit of work with the processed-event mark; `EndSession` and
  `RecordUnitStatus` both report whether the copy changed.
- The design that preceded the code said no path locks two tasks. That is false:
  `CompleteTask.completeBatchMember` locks the completed task, then reads the batch, then locks the batch's
  NEXT open member, in the batch's stop order, not in id order. A release is therefore not the first path to
  lock two tasks; it is the first to lock many and the first to lock them in a defined order.
- `tasks.lease_station_id` has no index, and the copy has no read of which stations hold an open session on a
  unit.
- The Postgres read of a task's open batch, `WorkBatchRepo.FindOpenByTaskId`, returned a batch holding ONLY the
  member asked for: its join filtered the member rows by task id. The in-memory double returns the whole batch,
  so every use case test passed while a real database would have completed or abandoned a batch as soon as the
  one member it was shown completed or left. The completion hook never saw a next member either, so the lock
  window of decision 5 only exists once the read is right. The release depends on this read for the rule "abandon
  the batch when no member remains", so this change fixes it (decision 6).

## Decision

1. **A release is a consequence of applying an equipment fact, in the same unit of work.** After the copy
   write of an equipment event, inside the same unit of work and therefore the same transaction as the
   processed-event mark, `usecases.ReleaseLeasesWithoutEquipment` runs. A failure anywhere in it fails the
   whole event: the transaction rolls back, the mark with it, and the consumer retries the same message with
   its capped backoff until it applies (the equipment consumer never gives up on a failing apply, never
   dead-letters it and never commits its offset). There is no second mechanism and no timer.
2. **Two triggers, both on a real change.** (a) A sign-off for which `EndSession` reported `changed`: the
   station is the one the session row carries (the sign-on's), never inferred from the event alone, because
   the sign-off's station is optional. (b) A unit status for which `RecordUnitStatus` reported `changed` and
   whose status grants nothing: every station with an OPEN session on that unit is affected. What a status
   grants is decided by one function, `ports.EquipmentStatusGrants` (AVAILABLE and IN_USE), which the copy
   adapters use too; the release has no list of its own. A status that is usable, an ignored stale event, a
   sign-off that ended nothing (a duplicate, a placeholder that was already ended) trigger nothing. When one
   event is both, the station is released once, with the reason `EQUIPMENT_SIGNED_OFF`.
3. **Which tasks.** The candidates are the tasks leased at an affected station
   (`TaskRepo.FindClaimedByStation`, a read without a lock, served by the new `idx_tasks_lease_station`). A
   candidate is released only when all of these hold under its row lock: it is still leased by that station
   and the lease is not expired (an expired lease belongs to the lease sweep, ADR 0072 decision 8); it is
   subject to the equipment policy (the same site rule the claim applies, so a task the policy never matched
   against grants is never released); it needs at least one capability in the three equipment namespaces
   (a task needing nothing there is never released, whatever happened); and one of those needs is NOT held by
   the station any more. "Held" is recomputed with the union the claimer uses: the station's registered
   capabilities plus the grants of its CURRENT occupant (`GrantsFor(station, occupant, at)`), at the later of
   the clock and the session's end so that a sign-off stamped a few milliseconds ahead of this host's clock
   is not still counted. A station nobody occupies holds nothing. A task whose need is still met by ANOTHER
   unit the occupant holds is kept: that is why the release recomputes instead of reacting to the unit.
4. **Lock order, owned by the release.** The release reads its candidates without a lock, sorts them by task
   id, locks ALL of them first, in ascending id, with the same `FindById` (`FOR UPDATE`) every path uses, and
   only then detaches batches and saves. A guard owned by the release (`ErrLockOrder`, like the one in
   equipment-management) refuses a lock request for an id lower than one the release already holds, and
   re-reading an id already held is fine. The guard is opt-in and lives in the use cases that lock several
   tasks: the release and, since decision 5 changed, `CompleteTask` use it; it is NOT a rule of `FindById`, which
   every single-task path calls. Two concurrent
   releases over overlapping task sets therefore cannot deadlock each other, which a test runs against
   Postgres.
5. **`CompleteTask` locks in the release's order, so the two cannot deadlock.** *Changed because* the first version
   of this decision recorded a window as left open: a release that holds task A and wants task B could meet a
   `CompleteTask` on B whose batch's next member is A, which holds B and wants A; Postgres aborted one side with a
   deadlock error (retried, harmless, but real), because `CompleteTask` locked the completed task first, then
   the batch, then the next member in stop order, and a stop order is not an id order. The window is closed
   in `CompleteTask`, not tolerated:
   - **The rule.** Every path that locks more than one task locks them in ascending task id, and takes the batch row
     after the task rows. The release (decision 4) and `CompleteTask` do. The lease sweep and the batch renewal hold
     no more than one task lock at a time (each of their statements commits on its own), and batch formation writes
     the batch only after its claims have committed, so none of them can close a cycle.
   - **How `CompleteTask` obeys it.** Before any lock it reads the task's open batch without a lock. The members of
     a batch are fixed when it forms and a member never reopens, so the members open at that read are a superset of
     whoever can be the next stop once the locks are held. It locks the completed task and every one of those
     members in one ascending pass through the same guard as the release (`ErrLockOrder`), inside the unit of work.
     Only then does it read the batch again: a member that was not open at the first read never opens later, so the
     next member the second read names is always one already held. The batch row is first written afterwards, by
     the batch save. (The lease sweep detaches a member from its batch before it takes that task's lock; that
     race predates this change, and the sweep holds no lock while it does it, so it cannot cross a lock order.)
     The behaviour is otherwise unchanged: the same events, the same refusals, and the next stop's work clock
     still starts at the completion.
   - **Why not the alternatives.** Locking the next member before the batch row alone does not help: the next member
     would still be locked after the completed task, in descending order when its id is lower. A read without a lock
     and a compare-and-set on the next member's version would add a retry path and a new failure to a completion
     that has none today. Locking the open members costs at most the batch maximum of row locks (default 4, all
     leased to the same station) held until commit.
   - **What can still fail.** A task joins an open batch only when the batch forms, after its claim committed. A
     completion that read no batch, and whose task then turns out to be in one that formed in the meantime, may need
     a lock below one it holds: the guard refuses it with `ErrLockOrder` before any statement is sent, the unit of
     work rolls back and the client retries like any other server error. That is a refusal, never a wait, so it
     cannot deadlock. A test runs a release and a completion over one batch, in the stop order that used to cross,
     many times against Postgres and requires zero deadlock aborts.
6. **Same effect as the lease sweep, and the batch is kept in step.** The task goes to Pending through
   `Task.ReleaseLease` (the very state change `ExpireLeaseIfDue` makes), and a member of an open work batch
   is detached by the same code the sweep uses (one helper now shared by both, not a copy): the batch is
   abandoned and `WorkBatchAbandoned` raised when no member remains (which needs `FindOpenByTaskId` to load every member
   of the batch, fixed here and pinned by a Postgres test), so a station is never left blocked by an
   open batch of tasks it can no longer do. The release does not lock the batch row, exactly as the sweep does
   not; a batch row read-modify-write is a hazard that predates this change and is not widened beyond what a
   sweep already does.
7. **Facts, on both topics.** Per released task, in this order and in the same unit of work as the save:
   `TaskLeaseReleased` (task id, task type, station id, reason, release instant), `TaskAvailable` (the task
   re-enters the pool, as after an expiry) and, where it applies, `WorkBatchAbandoned`. `TaskLeaseReleased`
   goes through the transactional outbox to `warehouse.fulfillment.events` and `warehouse.fulfillment.analytics`,
   type `com.warehouse.wes.fulfillment-execution.task.TaskLeaseReleased`, dataschema
   `urn:warehouse:fulfillment-execution:events:TaskLeaseReleased:v1` (`analytics` on the second topic), keyed by
   the task id. The reason is `EQUIPMENT_UNAVAILABLE` (the unit left service) or `EQUIPMENT_SIGNED_OFF` (the
   person signed off). The task type is on the domain event, so the encoder reads no task and takes no lock of
   its own. A fitness test requires the event on both topics; it covers this event only and is not
   retroactive for the events that predate it.
8. **Idempotent by state, never by memory.** A redelivered CloudEvents id is deduped by the processed-event
   mark. A different event that finds nothing to do (the lease is gone, the task completed, another station
   holds it, the sweep got there first, whoever of the release and the sweep commits first wins and the other
   finds nothing) releases nothing and publishes nothing. A completed task is never released. There is no
   table of released leases and no reason kept on the task: the server does not remember why a lease ended.
9. **How the person finds out.** The release tells the person nothing directly. The floor client learns from
   `409 task-not-claimed` on its next renew or complete and explains it from the unit's status; this change
   adds no client code. The sign-off flow of the client disables sign-off while a task is held, which removes
   the usual race with a release.
10. **The rollout gate.** `EQUIPMENT_REQUIREMENTS=off` builds nothing (the consumer is not even built, so
    nothing calls the release). `shadow` computes the release and applies none of it: it counts each task that
    `on` would have released in `fulfillment.equipment.releases_would_apply` (attributes `task.type` and
    `release.reason`) and logs it at DEBUG with every external value passed through `logSafe`. A failure of that computation under `shadow` is logged at WARN and never fails the equipment event: the mode that only counts cannot stall the copy (a failed statement inside the Postgres transaction still fails it, like any database failure). `on` releases and
    counts `fulfillment.equipment.lease_releases` with the same attributes. No station, unit, occupant or task
    id is ever a metric attribute.
11. **No consumer acts on it yet.** `TaskLeaseReleased` carries `x-no-consumer-reason` in the AsyncAPI document:
    exception-management is the intended consumer once it handles equipment stalls, and until then it reaches
    this service's analytics projector only. The rule that undone states are published is met; that someone
    acts on them is not claimed.
12. **Reads added.** `TaskRepo.FindClaimedByStation(stationId)` and, on the copy, a read of the stations that
    hold an open session on a unit and a read of a session's station (`ports.EquipmentSessions`), each in the
    in-memory and the Postgres adapter and in the one contract suite both pass. Migration 0032 adds
    `idx_tasks_lease_station` on `tasks (lease_station_id, id)` (partial, for the claimed rows, so a station's leased tasks come out in id order) and a partial index
    on open sessions by unit.

## Consequences

- A person who loses their equipment loses the task at the next renew or complete, and the task is back in the
  pool within the event's own latency, for a station with a better-equipped occupant to claim. Between the event
  and the person's next tap the old holder may still look at the task; their renew and complete are refused.
- An event whose release keeps failing is retried without end and holds back the later events of its
  partition, so the copy lags, until the cause is fixed; the consumer's error log names the event and the
  runbook says what to read. Nothing is half applied meanwhile.
- A sign-off arriving for a session whose sign-on never reached this service releases nothing, because that
  session granted nothing; a lease the claim let through before the copy had the sign-on is only caught the day
  a sign-off or status event for the station arrives.
- Tasks created before the mode was flipped carry no equipment needs and are never released (legacy by design,
  ADR 0072 decision 3).
- A release and a completion cannot deadlock (decision 5). A deadlock error (`40P01`) from either would mean a new
  path took task locks out of ascending id order: a defect to fix, not a condition to wait out.
