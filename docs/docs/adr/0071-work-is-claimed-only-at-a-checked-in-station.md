---
id: 0071-work-is-claimed-only-at-a-checked-in-station
slug: /adr/0071-work-is-claimed-only-at-a-checked-in-station
title: 71. Work is claimed only at a checked-in station
sidebar_label: "71. Claim needs a checked-in station"
description: "ADR 0071 — with CLAIM_REQUIRES_CHECKIN on (the default since every in-fleet claimer checks in first; false switches it off), POST /stations/{stationId}/task-claims and POST /stations/{stationId}/work-batches refuse a station nobody is checked in at with 409 station-not-checked-in (RETRYABLE) before the pool is read."
---

# 71. Work is claimed only at a checked-in station

## Status

Accepted. Decided 2026-12-13. Default switched on 2026-12-14, once every
in-fleet claimer checked in first (see Rollout below). Builds on the occupancy of
[ADR-0014](./0014-labor-performance-integration-hooks.md) and the replay classes of
[ADR-0066](./0066-idempotency-replay-classes.md); none of those bodies is edited.
It qualifies a consequence of
[ADR-0002](./0002-pull-based-claimnext-dispatch.md) ("`ClaimNext` does not
consult `Station.occupant`"): that holds only while `CLAIM_REQUIRES_CHECKIN` is
`false`; ADR-0002's body is not edited.

## Context

A station records who is checked in at it (`Station.CheckIn` / `CheckOut`,
`POST /stations/{stationId}/check-ins`), and that occupant is stamped as
`associate_id` on `TaskCompleted`. The dispatch path did not read it: the claimer
(`claim_core.go`, shared by `ClaimNext` and `FormWorkBatch`) checked only that
the station was registered and had the capabilities. An unattended station could
take work, keep it leased, and complete it with no associate, so labor
attribution and the station's real capacity both drifted.

Who claimed when the rule was decided, on develop of the fleet:

- warehouse-floor-client shows "Pull work" only once a badge is checked in.
- the e2e-tests sims (`cmd/warehouse-day`, `internal/sim/floor`) check in before
  they claim.
- several e2e-tests scenarios (`bootstrap`, `flow_balance_exception`,
  `inter_warehouse_transfer`, `phase5_b` and the `soak_backlog_ramp` worker
  loop) claimed with no check-in step; only `labor_performance` checked in.
  They now check in first, and the harness runs this service with
  `CLAIM_REQUIRES_CHECKIN=true`.
- no MCP tool and no A2A skill of this service claims, and no consumer does.

## Decision

1. The claimer refuses a claim at a station whose `IsOccupied()` is false with
   `usecases.ErrStationNotCheckedIn` when the rule is on. The check runs after
   the station lookup (`station-not-found` still wins) and before the pool is
   read: nothing is claimed, no lease is taken, no event is published, and an
   empty pool does not hide the refusal. The Task aggregate does not read
   Station; the rule lives in the use case that already loads both.
2. It covers both claim paths: `POST /stations/{stationId}/task-claims` and
   `POST /stations/{stationId}/work-batches` (the anchor and the companions are
   claimed through the same claimer).
3. Over HTTP it is `409` problem type `station-not-checked-in`, replay class
   RETRYABLE: occupancy changes on check-in, so the retry after a check-in must
   execute rather than replay the refusal.
4. `CLAIM_REQUIRES_CHECKIN` switches it: `true` | `false`, default `true`
   (unset or empty is `true`). `false` is the operator's switch off for a whole
   deployment. Anything else fails the boot naming the variable (a rule
   believed on but off, or off but on, is worse than a refused start). The
   chart renders it at `true` (`config.claimRequiresCheckin`), and `extraEnv`
   wins.
5. The claim requests carry no claimant (task-claims sends only `taskType`,
   work-batches has no body), so the rule is "someone is checked in", not
   "the caller is the occupant". Naming the claimant would be a new request
   field, which is not part of this decision.

## Consequences

- A claimer that never checks in gets `409 station-not-checked-in` on every
  claim. An operator who must keep such a claimer working sets
  `CLAIM_REQUIRES_CHECKIN=false` (chart `config.claimRequiresCheckin: "false"`
  or `extraEnv`) until it checks in; the runbook has the procedure.
- A floor client that loses its check-in (check-out, station re-registered) sees
  `409 station-not-checked-in` and checks in again; it is told before it waits on
  an empty queue.
- No new event, no new MCP tool or A2A skill, no AsyncAPI change.

## Rollout

1. The rule shipped switched off (`false`), so nothing changed on merge.
2. The e2e-tests scenarios that claimed without a check-in (`bootstrap`,
   `flow_balance_exception`, `inter_warehouse_transfer`, `phase5_b`,
   `soak_backlog_ramp`) check the station in first, and the harness starts
   this service with `CLAIM_REQUIRES_CHECKIN=true`.
3. The code default and the chart value are then `true`. The switch stays, so
   an operator can turn the rule off per deployment without a release.
