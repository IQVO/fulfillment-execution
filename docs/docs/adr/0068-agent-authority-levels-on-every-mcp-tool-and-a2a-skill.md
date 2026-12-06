---
id: 0068-agent-authority-levels-on-every-mcp-tool-and-a2a-skill
slug: /adr/0068-agent-authority-levels-on-every-mcp-tool-and-a2a-skill
title: 68. Agent authority levels on every MCP tool and A2A skill (AS-1)
sidebar_label: "68. Agent authority levels (AS-1)"
description: "ADR 0068 — Agentic Standard v2 AS-1: every MCP tool declares com.warehouse/authority in its _meta and every A2A skill carries one authority:L<n> tag. Six read tools and backlog_status are L1, complete_task (MCP and A2A) is L3; no L2, no L4. Pinned by runtime sensors and the 4th column of tool_registry.golden."
---

# 68. Agent authority levels on every MCP tool and A2A skill (AS-1)

## Status

Accepted (2026-12-06). Applies the fleet Agentic Standard v2 rule AS-1
(warehouse-docs `docs/architecture/agentic-standard.md` and
`agentic-coordination.md`) to this context, the shape of product-master's
reference implementation (its PR #87). Number 0067 is held by the open
material-flow-control transport PR (#357), so this ADR takes 0068.

## Context

The fleet capability graph (warehouse-docs
`docs/architecture/agent-capability-graph.json`) listed every agent route of
this context as `unclassified`: the five default MCP tools
(`get_queue_status`, `find_claimable_work`, `diagnose_stuck_tasks`,
`get_work_batch`, `complete_task`) and both A2A skills (`backlog_status`,
`complete_task`). An unclassified route tells a caller nothing about what
it may do on its own: the warehouse-ops-agent reasoner carries
`diagnose_stuck_tasks` and `get_queue_status` on a "pending unclassified"
exception list for exactly that reason.

AS-1 defines the levels: **L1** reads facts and changes nothing; **L2** is a
read-only recommendation or proposal (ReadOnlyHint true, raises no event);
**L3** changes state and the caller is accountable; **L4** is an autonomous
write with no human gate, granted only by an ADR.

## Decision

Every MCP tool this server can register declares exactly one level in its
`tools/list` `_meta` under `com.warehouse/authority`
(`internal/adapters/inbound/mcp/authority.go`: the key, the two levels in
use and `authorityMeta`), the two report tools registered only when
`REPORTS_BASE_URL` is set included. Every A2A skill on the Agent Card carries
exactly one `authority:L<n>` tag next to its existing `read` / `write` tag.

| Surface | Route | Registered | Level | Why |
| --- | --- | --- | --- | --- |
| MCP | `get_queue_status` | always | L1 | Pending depth of one queue (`GetQueueDepth`), a fact |
| MCP | `find_claimable_work` | always | L1 | The claimable candidates and the earliest-CPT one, ordered by the same key `ClaimNext` uses; it reports that ordering, it does not propose or claim anything |
| MCP | `diagnose_stuck_tasks` | always | L1 | Claimed tasks whose lease has expired or expires within the window; the `reason` is the lease state in words, not a recommended action |
| MCP | `get_work_batch` | always | L1 | One work batch by id (`GetWorkBatch`, ADR 0063), a fact |
| MCP | `complete_task` | always | **L3** | Runs `CompleteTask`: changes the task to Completed and publishes `TaskCompleted` through the transactional outbox |
| MCP | `get_fulfillment_throughput_report` | `REPORTS_BASE_URL` set | L1 | Forwards `GET /reports/throughput` of `cmd/fulfillment-reports`, a fact |
| MCP | `get_on_time_to_cpt` | `REPORTS_BASE_URL` set | L1 | The on-time-to-CPT counts and rate (ADR 0026), a fact |
| A2A | `backlog_status` | always | L1 | Composed read of depth, claimable work and lapsing leases for one path; "Changes nothing" |
| A2A | `complete_task` | always | **L3** | The same `CompleteTask` write as the MCP tool (ADR 0059) |

Reasoning for the levels that are not L1:

- **`complete_task` (MCP and A2A) is L3.** It is the one write either agent
  surface offers and it is reachable today: a model can complete a claimed
  task on a station's behalf. It stays exactly as wide as before. Its
  safety comes from the domain, not from an idempotency key: the MCP and A2A
  calls carry no `Idempotency-Key` (only REST does, ADR 0060), and a repeat
  is rejected as already completed (at-most-once, claim ownership, the
  RELOCATE/REPLENISH confirmation the operator must supply).
- **No route is L2.** No tool or skill here returns a proposal: the
  "best" claimable task and the stuck-task reasons are deterministic
  readings of state, which is what L1 means.
- **No route is L4.** No ADR grants an autonomous write here, and the
  sensors fail on an L4 write.

Every read tool already declared `ReadOnlyHint: true`; no hint changed.

The declarations are pinned three ways:

- `internal/adapters/inbound/mcp/authority_fitness_test.go` lists every tool
  over the real Streamable HTTP handler **with the reports client wired**
  (so the conditional tools are checked too) and fails when a tool has no
  level or more than one, a non-read-only tool is not L3, a read-only tool
  is not L1/L2, or a tool's level differs from the table above;
- `internal/adapters/inbound/a2a/authority_test.go` does the same for the
  Agent Card's skill tags (`write` => L3, otherwise L1/L2);
- `testdata/tool_registry.golden` gains a 4th TSV column, `authority`
  (name, readOnly, destructive, authority), for the default surface the
  fleet catalogue reads.

The level is a declaration for callers and reviewers, not access control:
the agent surfaces stay unauthenticated like REST (ADR 0022).

## Consequences

- The capability graph can classify all seven routes of the catalogue
  (five MCP tools, two A2A skills); the warehouse-ops-agent reasoner can
  drop `diagnose_stuck_tasks` and `get_queue_status` from its "pending
  unclassified" exception list once this merges.
- A new tool or skill cannot merge without a level: the sensors reject an
  unknown name, and this table is where its level is argued.
- The golden registry still pins the default surface only (ADR 0008 / the
  governance charter); the two report tools' levels are pinned by the
  fitness test, not the golden.
- Only AS-1 is in scope: the stateless handler, resources and prompts parts
  of the reference implementation are not adopted here.
