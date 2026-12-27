---
id: 0081-a-count-is-executed-as-a-task
title: "0081. A bin count is executed as a COUNT task"
sidebar_label: "0081. A count is executed as a task"
description: "ADR 0081 — work released on the COUNT path becomes a blind COUNT task; its TaskCompleted carries count_ref and counted_quantity. Off unless COUNT_TASKS_MODE=on."
---

# 0081. A bin count is executed as a COUNT task

## Status

Accepted.

## Context

inventory-storage raises count tasks and wes-work-planning releases them on the `COUNT` path with
`WorkReleased.data.count {count_task_id, bin, sku?, reason}`. Nobody on the floor could execute one.

## Decision

1. A release on the `COUNT` path creates a task of type `COUNT` (migration 0036). The count block and
   the path must come together. The path is declared as data in the process-path catalogue.
2. `COUNT_TASKS_MODE` is `off` (default) or `on`. Off refuses the release, which is dead-lettered.
   Turn it on before wes-work-planning's `COUNT_MODE`.
3. The count is blind: no expected quantity is received, stored or returned.
4. `POST /tasks/{id}/completions {stationId, countedQuantity, fromBin?}`. 0 is an empty bin;
   `fromBin` is an optional scan that must equal the bin. Refusals are `count-confirmation-required`
   and `invalid-count-confirmation`.
5. `TaskCompleted` gains the optional `count_ref` and `counted_quantity`, with `from_bin` and, for a
   one-SKU count, `sku`. It has no `quantity`, so no consumer reads it as a stock move.

## Consequences

- The counted result is booked by inventory-storage, not here.
- A COUNT task is completed through REST only; the MCP and A2A completion tools take no count.
- A COUNT task has no placement: it is not announced on the open-task pool and publishes no
  `site_id`. It takes no equipment needs.
- A release refused while off is not replayed by itself; redrive the dead-letter topic.
