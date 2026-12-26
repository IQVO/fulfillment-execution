---
id: 0080-a-picker-reports-a-short-pick
title: "0080. A picker can report a short pick"
sidebar_label: "0080. A picker reports a short pick"
description: "ADR 0080 — POST /tasks/{id}/pick-shortages ends a PICK task in the terminal status SHORTED and publishes PickShortReported instead of TaskCompleted; reservation recovery stays manual."
---

# 0080. A picker can report a short pick

## Status

Accepted. Supersedes [ADR 0040](./0040-task-completed-carries-order-ref.md) decision 6 for reported
shorts only.

## Context

ADR 0040 decision 6 left short picks unmodelled. A short task either could not complete (planned
pick) or completed as full (pick without a plan). No context could record that a bin held less than
asked, so nothing could raise a count.

## Decision

1. `POST /tasks/{id}/pick-shortages {stationId, reason, pickedQuantity, binId?, sku?}`, under the
   claim rules of completion. `reason` is `NOT_FOUND`, `INSUFFICIENT` or `DAMAGED`.
2. `binId` and `sku` come from the pick plan. They are required in the body when the plan does not
   name them (`pick-shortage-bin-required`). A value that differs from the plan, or a
   `pickedQuantity` that is not below the planned quantity, is `invalid-pick-shortage`. Another task
   type is `pick-shortage-not-a-pick-task`.
3. The task ends in the new terminal status `SHORTED` and keeps the report (migration 0034). Every
   later action on it answers `task-already-completed`.
4. `com.warehouse.wes.fulfillment-execution.task.PickShortReported` is published on
   `warehouse.fulfillment.events` through the outbox, keyed by task id:
   `{task_id, sku, bin, reason, picked_quantity, requested_quantity?, order_ref?, line_no?, site_id?}`.
   No station or worker id. `TaskCompleted` is not published.
5. The shorted stop leaves its work batch and the next stop's work clock starts. A goods-to-person
   container is returned as after a completion.

## Consequences

- Reservation recovery stays manual (revoke, re-release). A consolidation waiting for the line keeps
  waiting. wes-work-planning receives no completion, so the work unit keeps its WIP slot until it
  consumes the new event.
- `SHORTED` is new response enum growth; readers must tolerate it.
- The route is new: nothing calls it until the floor client does.
- The event goes to the integration topic only, so throughput reports do not count shorts yet.
