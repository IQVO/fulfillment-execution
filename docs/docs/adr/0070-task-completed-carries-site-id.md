---
id: 0070-task-completed-carries-site-id
slug: /adr/0070-task-completed-carries-site-id
title: 70. TaskCompleted carries an optional site_id
sidebar_label: "70. TaskCompleted carries site_id"
description: "ADR 0070 — TaskCompleted v1 (integration topic) gains an optional top-level site_id, the first known of the task's order site (ADR 0065), its placement site (pick plan, or the site segment of a RELOCATE/REPLENISH bin) and its transfer site, only when it matches ^[A-Z0-9]+$ and omitted when unknown, so warehouse-planning stops crediting every completion to one configured site. Additive, still v1."
---

# 70. TaskCompleted carries an optional site_id

## Status

Accepted. Decided 2026-12-13. Extends the published `TaskCompleted` contract of
[ADR-0004](./0004-kafka-integration-events-and-envelope.md),
[ADR-0040](./0040-task-completed-carries-order-ref.md) and
[ADR-0041](./0041-task-completed-carries-line-no.md) additively, and reuses the
order site of
[ADR-0065](./0065-the-orders-site-travels-from-work-released-to-package-manifested.md);
none of those bodies is edited. This is the producer half of the hot spot "task
completions carry no site, so every completion goes to one configured site"
(warehouse-planning ADR 0017); warehouse-planning reads the field in its own
later change.

## Context

`TaskCompleted` says which task, station, work unit, order and line finished,
but not **where**. warehouse-planning folds completions into its observed
throughput per site and, with no site on the event, credits every completion to
the one site it is configured with. In a multi-site estate that is wrong for
every other site.

The service already knows the site. The loaded `Task` keeps the order site of
order work (`tasks.order_site_id`, ADR 0065; the PACK task inherits it from its
PICK tasks), a placement (`Task.Placement()`: the pick plan's site, or the site
segment of a RELOCATE/REPLENISH bin, the rule `TaskAvailable` already uses) and,
for transfer work, the transfer block's site. The encoder already loads the Task
to fill `order_ref` and `line_no`.

## Decision

1. **Add `site_id`** to the top level of `data` of `TaskCompleted` on
   `warehouse.fulfillment.events` (dataschema
   `urn:warehouse:fulfillment-execution:events:TaskCompleted:v1`): an optional
   string matching `^[A-Z0-9]+$`, `omitempty`.
2. **Resolution order, first valid wins**, in `encodeTaskCompleted`
   (`completedTaskSite`) from the Task read through `TaskRepo.FindById`:
   1. the **order site** (`Task.OrderSiteId()`);
   2. the **placement site** (`Task.Placement().SiteId`);
   3. the **transfer block's site** (`Task.Transfer().SiteId`).
3. **Order before placement is a decision the owner can flip.** The order site
   is where the order was told to ship from; the placement site is where the
   stock physically was picked. They differ only if an order names a site other
   than the bin it was planned from. We chose the order site because it is the
   explicit statement the customer-facing chain (ADR 0065) already publishes on
   `PackageManifested`, so both events agree. Flipping it is a reorder of the
   candidates in `completedTaskSite` plus this paragraph.
4. **Invalid or unknown means omitted.** A candidate failing `^[A-Z0-9]+$`
   (`ParseOrderSite`) is dropped and the next one is tried; if none is left the
   field is omitted, never `""`. A task that knows no site (and a completion for
   a task that can no longer be found) publishes the same bytes as before.
5. **Never derive a site** from a task id, a work unit id, an order reference or
   a bin prefix that is not a well-formed location code. The placement site is
   the existing `Placement()` rule (the first of the seven segments of a
   facility-layout location code), not a new heuristic.
6. **Stay v1.** An optional field is additive under the fleet CloudEvents
   standard; `type` and `dataschema` do not change. The analytics-topic
   `TaskCompleted` is not changed (its consumers read nothing about sites).
7. **No schema or migration change.** The value is computed at publish time from
   data already persisted.

## Consequences

### Easier

- warehouse-planning can credit a completion to the site it happened at, once
  its own change lands. Until then nothing changes for it (unknown fields are
  ignored).
- Release order is free: this change, the asyncapi pin refresh in the consumers
  and the consumer change can land in any order.

### Harder

- Tasks created through REST/MCP without a pick plan, transfer block or bin
  carry no site and still publish none; consumers keep their configured-site
  fallback for them.
- The site of a task is now defined by three sources in a fixed order. A task
  whose order site and placement site disagree publishes the order site
  (decision 3).
- **Consumer check** (origin/develop of the fleet, read only): labor-performance,
  inventory-storage, wes-work-planning and warehouse-planning decode
  `TaskCompleted` `data` with the CloudEvents SDK `DataAs` into structs that do
  not declare `site_id`; `DisallowUnknownFields` appears only in their A2A skill
  argument decoders, not on Kafka. Nothing breaks. Each keeps a pinned copy of
  this repo's asyncapi that will be refreshed by its own pin-bump.
