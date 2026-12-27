---
id: index
title: Architecture Decision Records
sidebar_label: About ADRs
sidebar_position: 0
slug: /adr/
description: Why this service keeps ADRs, the template it uses, and how to propose a new one.
---

# Architecture Decision Records

An **Architecture Decision Record (ADR)** captures a single architecturally
significant decision: the forces at play, the choice made, and what that
choice commits the team to. One decision, one file, numbered in the order they
were taken.

## Why these exist

Code shows *what* was built. Tests show that it works. Neither shows **why**
the obvious alternative was rejected — and that is the expensive knowledge to
lose.

Concretely, in this repository: nothing in `internal/domain/task/task.go`
explains why there is a lease rather than a database row lock, or why
`ExpireLeaseIfDue` is called before the already-claimed check inside `Claim`.
Both are load-bearing decisions with real alternatives, and both look like
arbitrary style choices to anyone reading the code cold. An ADR is the
cheapest possible place to put that reasoning: next to the code, in version
control, dated, and immutable once accepted.

The ADRs here are **reconstructed from decisions actually made in this
repository** — visible in `CLAUDE.md`, `TASKS.md`, `INTEGRATION.md`, the CI
workflow and the git history. They are not generic best-practice essays.

## The template

These records use [Michael Nygard's
template](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions),
the de facto standard, with five sections:

```markdown
# NNNN. Title in the imperative

## Status
Proposed | Accepted | Deprecated | Superseded by ADR-NNNN

## Context
The forces at play: technical, business, operational. Written in
value-neutral language — what is true, not what we want to do about it.

## Decision
The response to those forces, stated in the active voice:
"We will …"

## Consequences
What becomes easier and what becomes harder as a result. Both.
An ADR with only positive consequences is not describing a real decision.
```

Two properties make the format work, and are worth preserving:

- **The Context section is neutral.** If it argues for the decision, it has
  stopped describing the problem and started selling the solution — and a
  future reader can no longer tell whether the reasoning still holds.
- **The Consequences section is honest about costs.** Every decision here has
  a "what becomes harder" paragraph. Pull dispatch gave up global
  optimisation; leases gave up immediate detection of an abandoned claim.
  Recording that is the point.

## Lifecycle

ADRs are **immutable once accepted**. A decision that changes is not edited —
a new ADR supersedes it, and the old one's status becomes
`Superseded by ADR-NNNN`. The record of what was believed, and when, is as
valuable as the current answer.

## Proposing a new one

1. Copy the template above into `docs/docs/adr/NNNN-short-kebab-title.md`,
   taking the next free number.
2. Set the status to `Proposed` and open a PR.
3. Discuss in review. If the decision changes shape, edit the PR — the
   immutability rule starts at acceptance, not at drafting.
4. On merge, set the status to `Accepted`.
5. Add the file to the ADR list in `docs/sidebars.ts`.

If a decision supersedes an existing one, say so in both files: the new one
gets a "Supersedes ADR-NNNN" line in its Context, the old one gets
`Superseded by ADR-NNNN` in its Status.

## The records

| # | Title | Status |
| --- | --- | --- |
| [0001](./0001-hexagonal-ports-and-adapters.md) | Hexagonal (ports and adapters) architecture | Accepted |
| [0002](./0002-pull-based-claimnext-dispatch.md) | Pull-based `claimNext` dispatch over push assignment | Accepted |
| [0003](./0003-lease-based-at-most-once-claiming.md) | Lease-based at-most-once claiming over a hard lock | Accepted |
| [0004](./0004-kafka-integration-events-and-envelope.md) | Kafka for integration events, with a CloudEvents-typed catalogue | Superseded (envelope) by [ADR-0032](./0032-cloudevents-mandatory-envelope.md) |
| [0005](./0005-rfc-7807-problem-details.md) | RFC 7807 `application/problem+json` for every error response | Accepted |
| [0006](./0006-arch-go-architecture-fitness-tests.md) | arch-go fitness tests to enforce the dependency rule | Accepted |
| [0007](./0007-godog-bdd-acceptance-tests.md) | godog (Gherkin) acceptance tests for the invariants | Accepted |
| [0008](./0008-mcp-inbound-adapter.md) | Model Context Protocol as an inbound adapter, not a new service | Accepted (auth section superseded by [ADR-0022](./0022-remove-rest-mcp-auth.md)) |
| [0009](./0009-fragile-and-hazmat-handling-flags.md) | Fragile and hazmat handling flags carried on Task and Package | Accepted |
| [0010](./0010-package-segregation-and-sort-lane.md) | Live per-item DOT hazard classification, same-package segregation, and SortLane | Accepted (live lookup superseded by [ADR-0039](./0039-product-classification-local-copy.md)) |
| [0011](./0011-gift-wrap-handling-flag.md) | Gift wrap handling flag carried on Task and Package | Accepted |
| [0012](./0012-analytical-data-product.md) | Per-service analytical data product (report) via a separate analytics topic | Accepted |
| [0013](./0013-fulfillment-mfe-console-adoption.md) | Adopt the fleet's micro-frontend console architecture — `fulfillment-mfe`, `GET /tasks?orderRef=`, and CORS | Accepted |
| [0014](./0014-labor-performance-integration-hooks.md) | Labor-performance integration hooks — check-in/check-out wiring and `TaskCompleted` enrichment | Accepted |
| [0015](./0015-wcs-equipment-anti-corruption-seam.md) | Structural anti-corruption-layer seam for the (unbuilt) WCS tier | Accepted |
| [0016](./0016-rebin-and-order-consolidation.md) | REBIN task type and OrderConsolidation, kept inside fulfillment-execution | Accepted |
| [0017](./0017-process-path-catalogue-as-configuration.md) | Process-path catalogue as configuration, replacing the path_id-prefix guess | Accepted (Kafka-source boot order amended by [ADR-0044](./0044-listener-before-catalogue-replay.md)) |
| [0018](./0018-installed-capacity-read-endpoint.md) | Installed-capacity read endpoint for workforce-management's capacity ceiling | Accepted |
| [0019](./0019-standard-metrics-convention.md) | Standard metrics convention across the fleet (Tier 1 baseline, Tier 2 naming) | Accepted |
| [0020](./0020-transactional-outbox.md) | Transactional outbox feeding both the integration and analytics topics from one table, with an in-process relay | Accepted (relay retry amended by [ADR-0042](./0042-outbox-relay-attempt-cap.md)) |
| [0021](./0021-rest-identity-static-bearer-scopes.md) | Adopt the fleet REST identity — static bearer keys with read/read-write scopes, `AUTH_MODE` rollout gate | Superseded by [ADR-0022](./0022-remove-rest-mcp-auth.md) |
| [0022](./0022-remove-rest-mcp-auth.md) | Remove the REST + MCP static-bearer auth layer (fleet-wide auth removal) | Accepted |
| [0023](./0023-task-type-on-wire.md) | Put the completed task's own type on `TaskCompleted`'s wire payload, closing labor-performance's documented per-task-type gap | Accepted |
| [0024](./0024-station-location-code-and-workcenter-role-check.md) | Optional `Station.locationCode`, validated against facility-layout's WorkCenter role | Accepted |
| [0025](./0025-cpt-missed-sweep-and-package-manifested.md) | `TaskCPTMissed` sweep and `PackageManifested` on the outbox (companion to order-management ADR 0014 §5) | Accepted |
| [0026](./0026-on-time-to-cpt-kpi.md) | On-time-to-CPT KPI on the throughput analytics data product (companion to order-management ADR 0014 §6) | Accepted |
| [0027](./0027-cloudevents-envelope-migration.md) | Migrate `warehouse.fulfillment.events` to a CloudEvents 1.0 structured envelope via a dual-read/dual-write bake period; companion to wes-work-planning's own envelope-migration ADR-0021 | Superseded by [ADR-0032](./0032-cloudevents-mandatory-envelope.md) |
| [0028](./0028-idempotency-key-middleware.md) | Transactional Idempotency-Key middleware for `POST /tasks`, direct port of order-management ADR-0023 | Accepted |
| [0029](./0029-resilience-circuit-breakers-retry-dlq-shutdown.md) | Circuit breakers, jittered retry, dead-letter-queue hardening, and graceful shutdown for outbound dependencies, direct port of order-management ADR-0025 | Accepted (readiness also covers the Kafka catalogue warm-up, [ADR-0044](./0044-listener-before-catalogue-replay.md)) |
| [0030](./0030-horizontal-autoscaling-and-pgxpool-tuning.md) | Per-workload HorizontalPodAutoscaler and pgxpool MaxConns/statement_timeout tuning, direct port of order-management ADR-0026 | Accepted |
| [0031](./0031-migrations-direct-postgres-connection.md) | Run golang-migrate against a direct Postgres connection, not PgBouncer — direct port of order-management ADR-0029 | Accepted |
| [0032](./0032-cloudevents-mandatory-envelope.md) | CloudEvents 1.0 as the mandatory event envelope — every Kafka message (integration + analytics), SDK-built, no flat/dual modes | Accepted |
| [0033](./0033-package-read-model.md) | Package read model — `GET /packages/{id}` and `GET /packages?orderRef=`; SLAM stays `204` | Accepted |
| [0034](./0034-concurrency-control-for-consolidation-and-claim.md) | Optimistic/pessimistic concurrency for consolidation and claim CAS | Accepted |
| [0035](./0035-kafka-hash-partition-key.md) | Kafka hash partition key — every message keyed by its aggregate id; shared synchronous-writer settings | Accepted |
| [0036](./0036-transfer-task-types-and-facts.md) | Transfer task types (DISPATCH/ARRIVAL), atomic WorkReleased consumption, and per-work_kind transfer completion facts | Accepted |
| [0037](./0037-sweeps-scheduled-by-cronjob-default-on.md) | The two sweeps are scheduled by Helm CronJobs, on by default (expire-leases every minute, sweep-cpt-misses every 5 minutes) | Accepted |
| [0038](./0038-seal-package-expired-lease-is-not-claimed.md) | SealPackage with a missing or expired lease returns `task-not-claimed` (like Complete/RenewLease); another station's active lease stays `task-not-owner` | Accepted |
| [0039](./0039-product-classification-local-copy.md) | Product classification from a local copy of product-master's `ProductClassified` events; `PRODUCT_CLASSIFICATION_MODE=kafka\|permissive`, `http` rejected at boot | Accepted |
| [0040](./0040-task-completed-carries-order-ref.md) | `TaskCompleted` v1 (both topics) carries an optional `order_ref` so inventory-storage confirms picks per order; short picks not modelled | Accepted |
| [0041](./0041-task-completed-carries-line-no.md) | `WorkReleased.line_no` is stamped on the Task (`source_line_no`, order work only) and `TaskCompleted` v1 (both topics) carries an optional `line_no`, so inventory-storage confirms the picked line (per-line confirm-pick) | Accepted |
| [0042](./0042-outbox-relay-attempt-cap.md) | Outbox relay attempt cap: a row that failed `OUTBOX_MAX_ATTEMPTS` sends (default 20, 0 = unlimited) is excluded from claims, logged at ERROR and kept for inspection; later same-key rows overtake it | Accepted |
| [0043](./0043-reports-api-openapi-contract.md) | The `cmd/fulfillment-reports` routes are specified in `apis/openapi-reports.yaml`, linted, rendered as a generated Reports API reference and contract-tested against the real router | Accepted |
| [0044](./0044-listener-before-catalogue-replay.md) | With `PATH_CATALOGUE_SOURCE=kafka` the HTTP listener starts before the catalogue replay; `/healthz` answers at once, `/readyz` is 503 until the replay catches up, the `WorkReleased` consumer starts afterwards; a missed `WaitReadyTimeout` is still fatal | Accepted |
| [0045](./0045-drop-legacy-domain-events-table.md) | Migration 0018 drops the legacy `domain_events` table (created by 0001, never read or written); approved by the owner 2026-10-12 | Accepted |
| [0046](./0046-workreleased-consumer-commits-after-settle.md) | The `WorkReleased` consumer fetches and commits only after a message is settled; a shutdown mid-handle neither dead-letters nor commits it, so it is redelivered and deduplicated (amends 0029) | Accepted |
| [0047](./0047-relocate-tasks-execute-slot-plan-moves.md) | RELOCATE tasks execute approved slot-plan moves: `WorkReleased.data.relocation` carries the move, completion takes the confirmed `quantity` and the scanned `fromBin`/`toBin`, and `TaskCompleted` gains the additive `sku`, `from_bin`, `to_bin`, `quantity`, `relocation_ref` (slotting-optimization ADR 0010) | Accepted |
| [0048](./0048-sweep-cronjobs-fail-fast.md) | The sweep CronJobs run `/app/sweep`: per-attempt timeout, bounded backed-off retry, non-zero exit on give-up, Istio sidecar quit on every exit path; the render fails when the retry budget does not fit `activeDeadlineSeconds` (amends 0037) | Accepted |
| [0049](./0049-task-pool-events-task-available-and-task-claimed.md) | `TaskAvailable` and `TaskClaimed` on `warehouse.fulfillment.events`: raised from the same transaction as the pool change through the outbox; `priority_band` derives from the real `claimNext` ordering key (task type, CPT instant); only tasks with a determinable location are announced (RELOCATE at the time; REPLENISH since 0050, a sited PICK since 0062); consumer-first for task-interleaving | Accepted |
| [0050](./0050-replenish-tasks-execute-pick-face-replenishment.md) | REPLENISH tasks execute pick-face replenishment moves, mirroring RELOCATE (0047): `WorkReleased.data.replenishment` carries the move, the pairing rule and the confirmed `quantity` apply, `TaskCompleted` gains the additive `request_ref` (inventory-storage ADR 0041 applies it as a REPLENISHMENT relocation), `TaskAvailable` announces both bins; claimNext still orders by CPT only, so `URGENT` is recorded but not sorted first | Accepted |
| [0051](./0051-interleaving-hints-advise-claimnext.md) | `InterleavingHintIssued` is consumed into a one-active-hint-per-station copy (`interleaving_hints`); claimNext uses the active, unexpired hint only as a tie-break among same-priority-band peers, never across a CPT boundary; fail-open everywhere; CloudEvents-id dedupe in the same transaction as the hint upsert | Accepted (consumer modes amended by [ADR-0052](./0052-postgres-and-kafka-are-the-only-runtime.md)) |
| [0052](./0052-postgres-and-kafka-are-the-only-runtime.md) | Postgres and Kafka are the only runtime of every `cmd/` binary: boot errors naming the variable, no in-memory storage, log publisher or permissive/off mode, `/readyz` checks Postgres and a Kafka broker (never a topic), Idempotency-Key required, NUL is a client error, `contract` CI on real Postgres and Kafka, fitness test keeps the memory adapters out of `cmd/` | Accepted |
| [0053](./0053-promote-package-exception-facts-to-integration-topic.md) | `PackageDiverted` and `WeightDiscrepancyDetected` are published on `warehouse.fulfillment.events` as well as `warehouse.fulfillment.analytics` — same type, subject/key and byte-identical data — so exception-management can consume the SLAM divert facts; `LeaseExpired` is not promoted (amends 0032's publish list) | Accepted |
| [0054](./0054-case-and-each-pick-scans-and-break-case-task.md) | A PICK task confirms by EACH or CASE GTIN scan against a local PackView with a SKU guard; a BREAK_CASE task asks inventory-storage to break a sealed case with a stable Idempotency-Key; quantities stay in eaches | Accepted |
| [0055](./0055-scan-idempotency-and-claimable-break-case.md) | Amends 0054: pick scans require an Idempotency-Key and replay the stored answer on a retry (never double-count); BREAK_CASE is claimable through claim-next | Accepted |
| [0056](./0056-ship-in-own-container.md) | Ship in own container: an order line that is exactly one full active CASE is sealed in the case itself (its GTIN, dims and weight), opt-in on seal-package, additive on the package and PackageSealed | Accepted |
| [0057](./0057-a-dead-background-loop-takes-the-process-down.md) | A Kafka consumer or the outbox relay that returns while the service is meant to run ends the process (exit non-zero, pod restarted); a requested shutdown is clean; records the rule `serveUntilSignal` already implements and pins it with tests | Accepted |
| [0058](./0058-a2a-work-planning-delegation.md) | Delegating work requests to Work Planning over A2A: outbound a2a-go/v2 client (real Agent Card discovery) behind a `WorkPlanning` port, driven by `RequestNextWork` over `POST /paths/{pathId}/work-requests`; the authoritative fact still returns as the `WorkReleased` CloudEvent | Accepted |
| [0059](./0059-a2a-inbound-adapter.md) | A2A inbound adapter (third driving adapter): `cmd/a2a` on :8093, two curated skills over the REST/MCP use cases, `backlog_status` (read) and `complete_task` (write, the one write MCP offers), message-only with in-band RFC 7807 problems; `TaskCompleted` still leaves through the transactional outbox; independent of the ADR-0058 outbound client | Accepted |
| [0060](./0060-adopt-the-fleet-rest-api-guideline.md) | Adopt the fleet REST API guideline as a hard cutover: ten verb routes become nouns (`task-claims`, `check-ins`, `completions`, `slam-runs`, `task-lease-expirations`, ...), every `POST` behind one global `Idempotency-Key` middleware (`409 idempotency-key-reused`, `Idempotency-Replayed`, a 5xx is never stored), `GET /tasks` and `GET /packages` keyset-paged as `{items,nextCursor}` | Accepted |
| [0061](./0061-package-manifested-carries-ship-correlation.md) | `PackageManifested` carries the ship correlation outbound-shipping needs: additive optional `site_id`, `source_order_id`, `cpt`, `weight_g` (dataschema stays `:v1`, old bytes unchanged); `ArriveAtRebin` stamps the rebin PACK task's `sourceOrderId` so both package paths agree; `site_id` declared but omitted until a later wave sources it (sourced by [ADR 0065](./0065-the-orders-site-travels-from-work-released-to-package-manifested.md)) | Accepted |
| [0062](./0062-pick-tasks-are-announced-to-the-open-task-pool.md) | A PICK whose plan carries both `WorkReleased.data.pick.site_id` and `from_bin` (the producer's additive omit-when-unknown contract) gets a `Placement` and is announced with `TaskAvailable`, the pick face as both ends of the trip; a pick missing either is not announced and can only be an anchor, never a companion; `TaskAvailable` stays `:v1`, and every consumer of the topic must tolerate `task_type: "PICK"` | Accepted |
| [0063](./0063-work-batches-formed-at-assignment-behind-a-mode-gate.md) | A `WorkBatch` (one station's pick walk) forms at assignment time behind `PICK_BATCH_MODE` off\|shadow\|on (fleet default off): the anchor is exactly what `ClaimNext` would return — same shared claimer — companions are hinted same-CPT-band candidates in rank order filtered by capability and cart segregation, claimed per task compare-and-set; lease renewal covers every open member, an expired member detaches through the existing sweep; `TaskCompleted` gains optional `batch_id`/`batch_size` and `WorkBatchFormed/Completed/Abandoned` go to both topics; three REST routes and the `get_work_batch` MCP tool | Accepted |
| [0064](./0064-per-stop-work-clock-behind-the-batch.md) | The work clock runs per stop behind the batch: `work_started_at` (migration 0026, NULL = claim time so every pre-batching row keeps today's duration), a batched pick's clock starts when the previous stop completes, and `duration_seconds` uses `DurationBase()` so a non-batched `TaskCompleted` stays byte-identical | Accepted |
| [0065](./0065-the-orders-site-travels-from-work-released-to-package-manifested.md) | The order's fulfillment site travels from `WorkReleased.site_id` to `PackageManifested.site_id`: order work keeps it as `tasks.order_site_id` (migration 0028; invalid or absent = no site, never a DLQ; transfer work unchanged), the rebin PACK task inherits it from the order's PICK tasks through `TaskRepo.FindBySourceOrderId` (nothing added to `POST /rebin/arrivals`), and `PackageManifested` publishes `site_id` and falls back to the PACK task's CPT for `cpt` when the order has no SLAM task (a SLAM task's CPT still wins) | Accepted |
| [0066](./0066-idempotency-replay-classes.md) | Every problem type declares a replay class on its catalogue entry; a 2xx and a FINAL refusal are stored and replayed, a RETRYABLE refusal rolls the request back, key row included, so the retry executes — supersedes the stored-refusal design of ADR 0055 (owner decision 2026-11-23); no OUTCOME exists in this service | Accepted |
| [0067](./0067-fulfillment-execution-requests-container-transports-from-material-flow-control.md) | The `EquipmentCommandPort` gets its first two methods and a REST adapter to material-flow-control (WCS relationship 1): a task whose container must come out of automated storage waits in a new `AwaitingContainer` status until MFC's `ContainerArrivedAtStation` fact lands; commands leave through a command outbox and a dispatcher, never inside a unit of work; every attempt mints a new request id; an exhausted saga publishes `TaskTransportExhausted`; all behind `MATERIAL_FLOW_CONTROL_MODE` off\|http, default off | Accepted |
| [0068](./0068-agent-authority-levels-on-every-mcp-tool-and-a2a-skill.md) | Agent authority levels (AS-1): every MCP tool declares `com.warehouse/authority` in its `_meta` (the `REPORTS_BASE_URL`-conditional report tools too) and every A2A skill one `authority:L<n>` tag; the six read tools and `backlog_status` are L1, `complete_task` (MCP and A2A) is L3, no L2, no L4; pinned by runtime sensors and the 4th `authority` column of `tool_registry.golden` | Accepted |
| [0069](./0069-item-picked-is-raised-once-per-accepted-pick-scan.md) | `ConfirmPickScan` raises `ItemPicked` once per ACCEPTED scan (per scan, not per each; one extra outbox row per scan), inside the scan's unit of work, analytics topic only; rejected scans and `CompleteTask` raise none; the v1 payload gains optional `sku`, `gtin`, `level`, `added_eaches`, `picked_eaches`, `planned_eaches`, `order_ref`, `line_no` — amends [0012](./0012-analytical-data-product.md) and [0054](./0054-case-and-each-pick-scans-and-break-case-task.md) | Accepted |
| [0070](./0070-task-completed-carries-site-id.md) | `TaskCompleted` v1 (integration topic) carries an optional `site_id`: the first valid of the order site (ADR 0065), the placement site (pick plan, or the site segment of a RELOCATE/REPLENISH bin) and the transfer site, `^[A-Z0-9]+$`, omitted when unknown and never derived from an id; order-before-placement is a flippable decision; additive, still v1 | Accepted |
| [0071](./0071-work-is-claimed-only-at-a-checked-in-station.md) | With `CLAIM_REQUIRES_CHECKIN` on (the default `true`; `false` switches it off; anything but true\|false is a boot error), `task-claims` and `work-batches` refuse a station nobody is checked in at with `409 station-not-checked-in` (RETRYABLE) before the pool is read; the claim requests name no claimant, so the rule is "someone is checked in" | Accepted |
| [0072](./0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md) | A task's equipment needs (`access:<class>` from the aisle level, `hu:pallet` from the slot handling unit) are derived once at creation from local copies of facility-layout facts and stored as namespaced `shared.Capability` strings, frozen; the claimer matches them against the registered capabilities plus the grants of the equipment the station's CURRENT OCCUPANT signed on to; `409 equipment-required` (RETRYABLE); a new `Task.ReleaseLease` frees leases held by a unit that left service, with `TaskLeaseReleased`, and a wait nobody can end publishes `TaskWaitingForEquipment`; `EquipmentCommandPort` unchanged (ADR 0015 pinned by a fitness test); behind `EQUIPMENT_REQUIREMENTS` off\|shadow\|on plus a site allow-list, default off | Accepted |
| [0073](./0073-facility-layout-facts-are-copied-locally-to-derive-equipment-needs.md) | A consumer of facility-layout's `warehouse.facility.events` keeps two local tables (`aisle_access_copy`, `slot_handling_unit_copy`, migration 0030) that the creation-time derivation of ADR 0072 will read; it applies exactly four pinned types (`AisleAccessProfileDeclared`, `LocationSlotRegistered`, `LocationSlotHandlingUnitDeclared`, `LocationSlotDecommissioned`), is atomic and idempotent per CloudEvents id, ignores an occurrence older than the one it holds, and exists only while `EQUIPMENT_REQUIREMENTS` is `shadow` or `on` (`FACILITY_LAYOUT_CONSUMER_GROUP` required then; `off` starts nothing) | Accepted |
| [0074](./0074-equipment-sessions-and-unit-status-are-copied-locally-to-grant-station-capabilities.md) | A consumer of equipment-management's `warehouse.equipment-management.events` keeps two local tables (`equipment_unit_copy` with the producer's unit `version`, `equipment_session_copy` keyed by session id; migration 0031) that implement `ports.EquipmentGrants` for the claim rule of ADR 0072; it applies exactly three pinned types (`EquipmentSignedOn`, `EquipmentSignedOff`, `EquipmentAvailabilityChanged`; no type copy, no registration event), takes the producer's own snake_case names, keeps capabilities exactly as published and validates their grammar in the decoder (`access:` one upper-case class, `hu:` and `equip:` lower case; anything else is an invalid message), keeps the highest unit version (equal is a duplicate-safe fact), is atomic and idempotent per CloudEvents id, and exists only while `EQUIPMENT_REQUIREMENTS` is `shadow` or `on` (`EQUIPMENT_CONSUMER_GROUP` required then) | Accepted |
| [0075](./0075-fleet-observability-standard-v2.md) | Fleet observability standard v2: one HTTP chain (probes excluded), traced outbound clients, producer spans at the relay and on dead letters, consumer spans everywhere, bounded MCP/A2A span names, traced sweep job, decode errors that never quote the payload | Accepted |
| [0076](./0076-a-lease-is-released-when-the-equipment-it-needs-goes-away.md) | When a sign-off ends a session or a unit leaves service, in the same unit of work as the equipment copy write, every leased task at the affected station whose equipment needs are no longer held there (registered capabilities plus the current occupant's grants, recomputed) returns to the pool through `Task.ReleaseLease`, detaching its work-batch member like the lease sweep; the release locks its tasks in ascending id under its own `ErrLockOrder` guard (shared with `CompleteTask`, which locks the completed task and its batch's open members in the same ascending order, so a release and a completion cannot deadlock; not a rule of `FindById`), publishes `TaskLeaseReleased` on both topics plus `TaskAvailable` and `WorkBatchAbandoned`, is idempotent by state, only counts under `shadow`, and has no consumer yet | Accepted |
| [0077](./0077-package-manifested-carries-lines-and-own-container.md) | `PackageManifested` carries the package's `lines` and own `container` (additive, omitted when unknown) | Accepted |
| [0078](./0078-a-stations-equipment-is-readable-from-the-local-copies.md) | `GET /stations/{stationId}/equipment` (REST only, level L1, `Cache-Control: no-store`, no MCP tool, no A2A skill) answers from the local copies alone which units the station's occupant signed on to, which of them grant capabilities and the equipment capabilities of the union the claim matches against (computed by the claim's own function, filtered to `access:`, `hu:`, `equip:`); `off` answers `200` with empty lists and reads nothing from the copy, `shadow` previews what `on` uses, an unreadable copy is a 500 (never a smaller answer), an unknown station is the existing 404; no unit type until the copy keeps it | Accepted |
| [0079](./0079-a-task-waiting-for-equipment-nobody-holds-is-reported-once-by-a-sweep.md) | A sweep (`SweepEquipmentWaits`, `POST /equipment-wait-sweeps`, a CronJob every five minutes) publishes `TaskWaitingForEquipment` on both topics once per wait episode for a Pending task whose equipment needs no usable active session at its site can meet (missing = needs minus the union of the site's grants), after a configurable grace counted from the first pass that saw it uncovered; the episode is two nullable columns (`equipment_wait_since`, `equipment_wait_reported_at`, migration 0034) cleared by a claim, a release and a lease expiry; one task locked at a time in ascending id, never two, batch bounded; `off` is a no-op, `shadow` only counts; the union limit and the observed grace are stated; no consumer acts on it yet | Accepted |
| [0080](./0080-a-picker-reports-a-short-pick.md) | A picker reports a short pick: `POST /tasks/{id}/pick-shortages` ends the task in the terminal status `SHORTED` and publishes `PickShortReported` instead of `TaskCompleted`; reservation recovery stays manual | Accepted |
| [0081](./0081-a-count-is-executed-as-a-task.md) | Work released on the `COUNT` path becomes a blind `COUNT` task completed with `countedQuantity`; `TaskCompleted` gains `count_ref` and `counted_quantity`; off unless `COUNT_TASKS_MODE=on` | Accepted |
