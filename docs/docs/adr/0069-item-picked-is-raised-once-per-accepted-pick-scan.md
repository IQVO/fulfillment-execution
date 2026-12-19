---
id: 0069-item-picked-is-raised-once-per-accepted-pick-scan
slug: /adr/0069-item-picked-is-raised-once-per-accepted-pick-scan
title: 69. ItemPicked is raised once per accepted pick scan
sidebar_label: "69. ItemPicked per accepted scan"
description: "ADR 0069 — ConfirmPickScan raises ItemPicked once per ACCEPTED scan, in the scan's unit of work, on the analytics topic only; the v1 payload gains optional sku, gtin, level, added_eaches, picked_eaches, planned_eaches, order_ref and line_no. Amends ADR 0012 and ADR 0054."
---

# 69. ItemPicked is raised once per accepted pick scan

## Status

Accepted (2026-12-13). Amends [ADR-0012](./0012-analytical-data-product.md)
(the analytics event set: `ItemPicked` now has a producer) and
[ADR-0054](./0054-case-and-each-pick-scans-and-break-case-task.md) (an
accepted scan now also records a fact). ADR-0054's Decision text is
unchanged. Implemented on `develop` (status updated 2026-12-18 from Proposed; see commit 3eb974b).

## Context

`ItemPicked` was in the event catalogue, had a domain constructor and an
analytics encoder, and no use case raised it. The documentation (the
event-storming hotspot, the domain-events catalogue, the ubiquitous language,
the bounded-context canvas open question "raise or remove?") said why:
"picking is tracked per task, not per item". That stopped being true with
[ADR-0054](./0054-case-and-each-pick-scans-and-break-case-task.md) and
[ADR-0055](./0055-scan-idempotency-and-claimable-break-case.md): the floor
posts `POST /tasks/{id}/scans`, `ConfirmPickScan` resolves the GTIN against
the local PackView and adds eaches to the task. The item-level fact exists
and is persisted (`pickedEaches`), but nothing is published about it.

Alternatives considered:

1. **Retire `ItemPicked`.** Drops a named fact of the intended model that the
   scan path now makes real, and leaves the analytics side blind to pick
   progress between claim and completion.
2. **Raise it from `CompleteTask`.** Wrong moment and wrong count: one fact
   per task again, and the per-scan detail is gone by then.
3. **One occurrence per each.** A CASE scan of 2 x 12 would emit 24 outbox
   rows for one physical action. The operator's action is the scan.

## Decision

- **`ConfirmPickScan` raises one `ItemPicked` per ACCEPTED scan.** It gains an
  optional `Publisher ports.EventPublisher` (nil publishes nothing). The event
  is published after `Tasks.Save`, inside the same `atomically(UnitOfWork)`
  call, so the scan and its fact commit together or not at all (a publish
  error rolls the scan back, ADR-0020).
- **Rejected scans publish nothing.** Invalid or unknown GTIN, SKU or level
  mismatch, over-quantity, count below 1, wrong station, expired lease and an
  unknown task all return before `Save`. **`CompleteTask` raises no
  `ItemPicked`.**
- **Granularity is per scan, not per each.** `AddedEaches` carries what the
  scan added (`count`, or `count x unitsPerPack` for a CASE pick).
- **Idempotent replays are absorbed** by the `Idempotency-Key` middleware
  (ADR-0055, ADR-0066): a replay never reaches the use case, so it adds no
  row. The CloudEvents `id` is minted at encode time and stored in the outbox
  row, so relay redelivery keeps it stable.
- **Analytics topic only.** `ItemPicked` stays out of `inIntegrationContract`.
  The only consumer is this service's analytics projector, which acknowledges
  and ignores it.
- **Additive v1 payload** (the ADR-0040/0041 precedent; no `.v2`):
  `task_id` and `task_type` stay required and unchanged; OPTIONAL and
  omitted-when-empty: `sku`, `gtin`, `level`, `added_eaches`, `picked_eaches`,
  `planned_eaches`, `order_ref`, `line_no`. The legacy thin payload is
  byte-identical (`shared.NewItemPicked(id, at)` is unchanged and still
  encodes to the two fields); the scan form is
  `shared.NewItemPickedScan(id, at, ItemPickedScan{...})`. `order_ref` and
  `line_no` reuse the encoder's task lookups of `TaskCompleted`.
- The encoder lives in `analytics_publisher_item.go` (the file-length budget
  of `analytics_publisher.go`, as for the work-batch encoder).

## Consequences

- **One extra outbox row per accepted scan** (topic
  `warehouse.fulfillment.analytics`), written in the scan's transaction. A
  pick of N scans costs N rows; the integration topic is untouched.
- The analytics projector ignores the type today; a pick-progress report can
  be built on it later without another contract change.
- Pinned copies of the AsyncAPI in sibling repositories refresh through the
  normal pin process; nothing breaks meanwhile because the change is additive.
- The "ItemPicked never raised" hotspot and open question are closed in the
  documentation. Historic ADRs 0009, 0010, 0040 and 0041, which say it is
  never raised, carry a dated addendum; their bodies are unchanged.
- `system/2.0.5/interactions.yaml` (`declaredNotRaised`) describes release
  2.0.5 and is left alone; the next release's `system/<version>/` folder
  records the change.
