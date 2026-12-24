---
id: 0072-tasks-need-equipment-derived-at-creation-matched-at-claim
slug: /adr/0072-tasks-need-equipment-derived-at-creation-matched-at-claim
title: 72. Tasks need equipment - derived at creation, matched at claim
sidebar_label: "72. Tasks need equipment"
description: "ADR 0072 — a task's equipment needs (access class of the aisle level, pallet handling) are derived once at creation from local copies of facility-layout facts and stored as namespaced capabilities; the claimer matches them against the station's registered capabilities plus the grants of the equipment its CURRENT OCCUPANT signed on to; behind EQUIPMENT_REQUIREMENTS off|shadow|on, default off."
---

# 72. Tasks need equipment - derived at creation, matched at claim

## Status

Accepted. Decided 2026-12-22. It builds on the copy-table consumer pattern of
[ADR-0039](./0039-product-classification-local-copy.md), the replay classes of
[ADR-0066](./0066-idempotency-replay-classes.md), the transport saga of
[ADR-0067](./0067-fulfillment-execution-requests-container-transports-from-material-flow-control.md)
and the check-in rule of [ADR-0071](./0071-work-is-claimed-only-at-a-checked-in-station.md); it keeps
the anti-corruption rule of [ADR-0015](./0015-wcs-equipment-anti-corruption-seam.md). None of those
bodies is edited. The code lands in steps, every step dark behind
`EQUIPMENT_REQUIREMENTS=off` (decision 2), so merging changes nothing until an operator flips it.

## Context

A task is claimed by a station whose capabilities contain every capability the task requires
(`Task.Claim`, `shared.CapabilitySet.HasAll`). `shared.Capability` is already documented as "a
certification or equipment a station must have", but the requirements come only from the process
path (`pick`, `pack`, `slam`, `hazmat`...). Nothing says that a replenishment from level 06 of a
high-bay aisle needs a lift truck, or that a pallet move needs a pallet-capable truck: any
registered station can take it, and the person at it finds out at the rack.

Facts the design rests on, taken from the code:

- No `WorkReleased` block carries a handling unit. `ReplenishmentMove`, `RelocationMove`,
  `PickPlan` and `CaseBreak` carry bins, SKU and quantity only; a pick unit is `EACH` or `CASE`.
  The only published source of a handling unit is facility-layout's per-slot `handlingUnit`
  (that service's own ADR 0040).
- The service has no per-site configuration.
- `Task` has `Claim`, `RenewLease`, `Complete*` and `ExpireLeaseIfDue` and no release. The floor
  client renews its lease automatically while its page is open, so the lease timer never frees a
  task held by a unit that went out of service.
- Check-in and check-out publish no event ([ADR-0071](./0071-work-is-claimed-only-at-a-checked-in-station.md),
  the claim requests name no claimant), so a station cannot be trusted to still be operated by the
  person who signed a truck on.
- Every creator funnels through one seam, `CreateTask.save`; every claim (`ClaimNext` and
  `FormWorkBatch`) selects through one seam, the `claimer` in `claim_core.go`.
- Nothing purges `idempotency_keys` ([ADR-0066](./0066-idempotency-replay-classes.md)): a stored 2xx
  replays forever.

Corrections to assumptions made before the code was read, recorded so nobody builds on them:

1. The handling class does not come from the task's level. It comes from a small local copy of the
   slot's `handlingUnit`, next to the copy of the aisle access profile (decision 4).
2. "Per-site policy" has no home today; it becomes an environment policy
   `EQUIPMENT_REQUIREMENTS=off|shadow|on` plus an `EQUIPMENT_REQUIREMENTS_SITES` allow-list
   (decision 2).
3. "Return leases to the pool" needs a new domain operation, `Task.ReleaseLease`; the expiry timer
   cannot do it (decision 8).
4. Grants are matched to the OCCUPANT of the station, not only to the station (decision 6).
5. A task that waits for equipment nobody holds must not stall silently: a stall fact is part of the
   design (decision 9), not a recorded limitation.

## Decision

1. **Needs are capabilities of the existing type.** A task's equipment needs are strings of the
   existing `shared.Capability` type in three namespaces: `access:<class>` (class one of `FLOOR`,
   `STEP`, `LIFT_LOW`, `LIFT_HIGH`, `VNA`), `hu:<unit>` and `equip:<type>`. The claim match
   (`HasAll`) does not change. process-path-management stays the owner of the vocabulary. `FLOOR`
   derives nothing. A capability a station registered by hand (a literal `reach-truck`, even a
   literal `access:LIFT_HIGH`) keeps matching exactly as today.
2. **Policy.** `EQUIPMENT_REQUIREMENTS=off|shadow|on`, default `off`, boot-validated like
   `PICK_BATCH_MODE` (a typo fails the boot naming the variable), and
   `EQUIPMENT_REQUIREMENTS_SITES`, a comma-separated allow-list of site ids (empty with `shadow` or
   `on` means every site). `off`: no consumer, no copy read, no derivation, no grants, byte-identical
   behaviour. `shadow`: the consumers fill the copies, creation derives and counts what it would
   stamp, nothing is stamped and nothing is refused. `on`: needs are stamped on new tasks and
   enforced at claim. A task is subject to the policy when its site (the site segment of its first
   location, or the pick plan's site) is listed; a task whose site cannot be determined is never
   subject. `shadow` exists because the copies must be warm before `on`, and to count what `on`
   would refuse. No runtime policy API: per-site data would need an owner and an event, an
   allow-list needs neither.
3. **Derivation is a pure domain rule.** A new package `internal/domain/equipmentneed` derives the
   needs from the task type, the task's locations, the aisle access profile and the slot handling
   unit. The aisle and the level are read from the location code by pure string rules
   (`shared.AisleOfLocationCode`: segments 1-4 joined, the identity facility-layout gives its aisle;
   `shared.LevelOfLocationCode`: segment 6), the same style as `shared.SiteOfLocationCode`. A level
   resolves to `levelAccess[level]` when present, else the aisle's `accessClass`. `access:<class>`
   is derived for each location whose resolved class is neither absent nor `FLOOR`; a class this service does not know yet derives its own need (an unmet need shows at claim, a silent gap does not) and only a malformed class token is ignored. `hu:pallet` is
   derived for a REPLENISH or RELOCATE location whose slot handling unit is `PALLET`; a PICK never
   derives `hu:*` (its unit is `EACH` or `CASE`). `equip:<type>` is not derived: nothing in a task
   says "reach truck" except its access class; it exists as a grant (a unit type may add it). The
   locations come from a new `Task.NeedLocations()` (PICK: the pick face; RELOCATE and REPLENISH:
   the non-empty source and destination; BREAK_CASE: the loose bin; every other type none), never
   from `Task.Placement()`, which also gates `TaskAvailable` and must not widen. A bin that is not a
   well-formed location code has no aisle and no level and derives nothing. A task with no layout
   facts derives no extra capability: legacy by construction (a `POST /tasks` task has none).
4. **Facts come from local copies, never a call.** The aisle access profile and the slot handling
   unit are read from copy tables fed by facility-layout's events; the unit grants and statuses from
   a copy fed by equipment-management's events. Every copy follows ADR-0039: a version
   guard, the `processed_events` claim and the upsert in one unit of work, a stable consumer group
   from the environment, the earliest offset for a new group, only the full CloudEvents type
   applied, a malformed message skipped with a WARN, a transient failure retried. No synchronous
   call to a sibling context. A copy MISS (no profile, no slot row) means "no requirement"; a copy
   READ ERROR fails the creation, so the `WorkReleased` is retried, because an unconstrained
   equipment task is the unsafe outcome.
5. **Needs are derived once, at creation, and frozen.** The single seam is `CreateTask.save`. In
   `on` the derived set is added to the required capabilities before the save, so the same row, the
   `TaskAvailable.required_capabilities` field and `GET /tasks` carry it. A profile declared after
   a task exists does not change that task, and tasks Pending when the mode flips are not
   re-derived. The runbook flips the mode when little equipment-sensitive work is Pending, after
   `shadow` shows the consumers caught up. This is a known limit, not a defect.
6. **Effective capabilities are matched to the occupant.** At claim, the station's capabilities are
   `registered(S)` plus the grants of every session that is for the station S, for the associate
   currently checked in at S, not ended, on a unit whose status is usable (`AVAILABLE` or
   `IN_USE`; a unit with no status row yet is usable; a status with a lower revision than the stored
   one is ignored). A session left open by one person grants nothing to the next person who checks
   in at the same station. Sessions are keyed by session id, never by (unit, associate), so the same
   person signing on to the same unit tomorrow is a new session and not a replay. A grants read
   error falls back to the registered set with a WARN and a metric: closed for equipment work, open
   for everything else; this differs on purpose from decision 4's creation path.
7. **A new refusal, `409 equipment-required`, replay class RETRYABLE.** Raised only when nothing was
   claimed and at least one candidate failed solely on capabilities in the three namespaces (its
   path capabilities satisfied); otherwise the answer stays `no-claimable-task`. It applies to
   `task-claims` and `work-batches` alike (one claimer). RETRYABLE because nothing is committed and
   the answer changes when a sign-on event lands: the retry under the SAME `Idempotency-Key` must
   execute ([ADR-0066](./0066-idempotency-replay-classes.md)). In `off` and `shadow` the legacy
   answer is byte-identical.
8. **A new domain operation releases a lease.** `Task.ReleaseLease(stationId, now)` returns a task
   to Pending when the lease is the named station's and still active; an expired lease is left to
   the sweep, another station's lease is refused. It is event-driven, in the same unit of work as
   the copy apply, so a failed release retries the whole event. It locks each leased task with the
   row lock in ascending task-id order (this is the first path that locks more than one task, so
   the order is part of the decision), detaches a work-batch member exactly as the lease sweep
   does, and abandons the batch when none remains. It runs when a unit goes out of service and when
   a session ends. It publishes `TaskLeaseReleased` and `TaskAvailable` (and `WorkBatchAbandoned`
   where it applies) through the outbox.
9. **Stalls and undone states are published.** `TaskLeaseReleased` (task id, task type, station id,
   reason `EQUIPMENT_UNAVAILABLE` | `EQUIPMENT_SIGNED_OFF`, released at) is raised on both topics.
   A Pending task whose equipment needs no usable active session at its site can meet publishes
   `TaskWaitingForEquipment` (task id, task type, site id, missing capabilities, optional CPT,
   reported at), once per wait episode, from a sweep (a CronJob, like the other sweeps). The claim
   refusal itself publishes nothing (RETRYABLE: the transaction rolls back by design); it is counted.
   No consumer acts on either event yet; both events say so in the AsyncAPI document.
10. **The anti-corruption rule of ADR-0015 holds.** `EquipmentCommandPort` gains no method and
    nothing here imports `outbound/materialflow`. The domain sees `access:LIFT_HIGH`, `hu:pallet`,
    `equip:reach-truck` and nothing else: no unit id, no drive id, no command. A person-operated
    truck is not WCS equipment, and autonomous robots stay in their own context (a robot occupant
    never signs on, so it gets no grants). An architecture fitness test pins this: capability
    literals in the domain use only the three namespaces, the new packages carry no WCS token, and
    the new adapters do not import the material-flow adapter.
11. **How the policy variables are read.** `EQUIPMENT_REQUIREMENTS` is spelled exactly `off`,
    `shadow` or `on` (no case folding, no trimming), unset and empty are `off`, and anything else
    fails the boot with an error that names the variable, the pattern of
    [ADR-0071](./0071-work-is-claimed-only-at-a-checked-in-station.md). `EQUIPMENT_REQUIREMENTS_SITES`
    is split on commas, each entry trimmed and compared case-sensitively (as every site id is);
    a blank value is the empty list, an empty entry inside a non-blank value (`WH1,,WH2`, `WH1,`)
    fails the boot rather than being skipped, and a repeated id is kept once. The list is
    validated in every mode, so a typo fails before the flip and not at it; in `off` it is inert.
    An empty list with `shadow` or `on` means every site, so an operator who flips the mode
    without naming sites enforces everywhere; the list is how a rollout starts narrower. A task
    whose site cannot be determined is never subject, whatever the list says. Both variables are
    parsed at boot and nothing reads them until the later steps land: with neither set the process
    boots and behaves exactly as before, and no new variable is required. The chart renders the
    mode always (default `off`) and the list only when it is not empty.
12. **How the claim applies the rule.** One port, `ports.EquipmentGrants.GrantsFor(station,
    occupant, at)`, answers what the person checked in at the station holds at that instant; the
    claimer reads it once per claim, only with the policy `on`, and only for a station somebody
    occupies. The effective set is `registered ∪ grants`, built in the one place both claim paths
    already share, so the anchor and every companion of a work batch are matched alike. The
    union is monotone: adding a grant never turns a claimed task into a refusal. A task is
    matched against the effective set only when it is subject to the policy (its site is
    listed, or the list is empty); any other task keeps the registered match, so a site outside
    the allow-list sees the legacy answer even for an occupant who holds grants. `equipment-required`
    names the missing needs of the first candidate in claim order that failed only on equipment;
    a candidate that also lacks a path capability does not count. `shadow` answers exactly as
    `off` (the match uses the registered capabilities only, so a grant never makes a claim
    possible there); it reads the grants only after a claim found nothing, to count, with the
    occupant's grants added, whether `on` would have refused; a failed read is counted and is not
    a would-refuse. Counters are `fulfillment.equipment.claim_refusals`,
    `fulfillment.equipment.claim_would_refuse` and `fulfillment.equipment.grants_read_failures`,
    labelled by task type only. The composition root passes neither the policy nor a grants copy
    yet, so the claim keeps its legacy answers until the equipment copy lands; the creation reads the
    variables first (decision 13).
13. **How the creation applies the rule.** One use case, `NeedsDeriver`, runs as the first step of
    `CreateTask.save`, the seam every creator funnels through, while the task is still Pending and before
    the transport edge may move it to `AwaitingContainer` (a task that left Pending takes no needs). It is
    built in the composition root only in `shadow` or `on`, over the very lookups the layout consumer
    fills ([ADR-0073](./0073-facility-layout-facts-are-copied-locally-to-derive-equipment-needs.md)
    decision 8); in `off` there is no deriver, so no copy is read and a task is created exactly as
    before. The site gate is the one of decision 12 (the pick plan's site, else the site of the first
    location; an empty list means every site; no determinable site means not derived). A task with no
    locations (everything made through `POST /tasks`, and every type but PICK, RELOCATE, REPLENISH and
    BREAK_CASE) reads nothing. The copies are read on demand, an aisle once per creation and a slot only
    for the REPLENISH and RELOCATE locations: a PICK or BREAK_CASE never reads the slot copy. A miss is no
    requirement. A read error is decided per mode, on purpose: in `on` it fails the creation with nothing
    saved or published, so the `WorkReleased` consumer retries it and, when the retries run out, dead-letters
    it like any other failed creation (an unconstrained equipment task is the unsafe outcome); in `shadow`
    it is counted and logged at WARN and the creation goes on, because `shadow` must change nothing the
    service does and a failing read is exactly what that phase exists to reveal. A deriver without a layout
    port is a wiring error, not a silent skip. In `shadow` the derivation counts each need it would have
    stamped as `fulfillment.equipment.needs_derived`, labelled by task type and need, and logs the set at
    DEBUG; `fulfillment.equipment.needs_read_failures` counts failed reads in both modes. In `on` nothing is
    counted: the stored `requiredCapabilities` are the record.

## Consequences

- **Replay window.** A stored 2xx claim replays forever. A logically new claim must use a new key;
  the floor client mints one per tap and drops its outbox entry on any definitive answer. The
  residual case, an outbox replay after a reload answering "task T is yours" for a lease since
  released, ends at the next renew or complete with `409 task-not-claimed`, the same as a lease
  expiry today. Accepted; the middleware is not changed. The release itself is event-driven, so it
  has no HTTP key and is idempotent by state (a redelivered event finds no matching leased task).
- **Timers.** No timer is added for the waiting state. Lease expiry does not free a task held by a
  dead unit (the client renews), which is why release exists. The CPT-missed sweep keeps re-firing
  for a waiting task, which is right: the order is late. The transport saga acts on
  `AwaitingContainer` only, so its timers and the equipment wait do not overlap.
- **Union coverage.** The stall fact computes "missing" as the task's equipment needs minus the
  union of the grants of every usable active session at the task's site. The union can hide the
  case "one truck holds `access:LIFT_HIGH`, another only `hu:pallet`, and no single station holds
  both". Unit types grant complete sets in practice, and the CPT-missed event still re-fires. A
  known limit.
- **Frozen needs.** See decision 5. A task created before the aisle profile arrived keeps no
  access need; `shadow` before `on` is the mitigation.
- **Event lag.** A claim right after a sign-on may be refused until the event is applied; the floor
  client retries.
- **A session left open** by a person who left without signing off cannot grant a truck to the next
  occupant (decision 6); ending it is the producer's rule.
- **Contracts.** New optional values may appear in `TaskResponse.requiredCapabilities` and
  `TaskAvailable.required_capabilities` when `on` (additive); new events `TaskLeaseReleased` and
  `TaskWaitingForEquipment`; new problem type `equipment-required`; new consumed channels from
  facility-layout and equipment-management, each pinned byte for byte.
- **Pin chain has no circle.** facility-layout and equipment-management are producers only for this
  service; neither consumes anything from fulfillment-execution (a station id is an opaque string
  in a sign-on, and check-in and check-out publish no event). The pin of each producer's AsyncAPI
  document is taken after that producer merges. The one circle that could appear later is a
  consumer of `TaskLeaseReleased` inside equipment-management; it is broken by publishing this
  service's event first and pinning it there afterwards. This service's own pin of
  equipment-management never changes for it.
- **Not decided here.** Prohibited access classes, light equipment (carts, ladders, printers), a
  licence check at claim and load limits are separate decisions. `CLAUDE.md` gets one pointer line
  to this ADR in a separate, approved commit.
