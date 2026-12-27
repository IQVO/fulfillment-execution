# Mutation Testing — Domain Layer

Tool: [gremlins](https://github.com/go-gremlins/gremlins) v0.6.0, scoped to
`internal/domain/...` only (aggregate invariants — the highest-signal target
for mutation testing in this codebase, per QUALITY.md Stage 4).

## Command used

```sh
gremlins unleash ./internal/domain --workers 1 --timeout-coefficient 30
```

The first run with default flags (`gremlins unleash ./internal/domain`)
reported 18/31 mutants as `TIMED OUT` rather than `KILLED`/`LIVED`. This was a
tooling/environment artifact, not real gaps: gremlins runs `go test` once per
mutant in a fresh subprocess and, on this machine, the default per-mutant
timeout was too tight when several mutant test runs were scheduled
concurrently (`--workers` defaults to a value derived from `GOMAXPROCS`). The
underlying test suite itself is fast (`go test ./internal/domain/...`
completes in well under a second). Serializing mutant execution
(`--workers 1`) and widening the per-mutant timeout budget
(`--timeout-coefficient 30`, up from the default) eliminated every timeout
and produced a clean kill/live verdict for all 31 discovered mutants.

## Results

```
Killed: 31, Lived: 0, Not covered: 0
Timed out: 0, Not viable: 0, Skipped: 0
Test efficacy: 100.00%
Mutator coverage: 100.00%
```

- **Mutator coverage: 100%** — every mutant gremlins could generate in
  `internal/domain/...` landed on a line reachable by the existing test
  suite (0 "not covered").
- **Test efficacy: 100%** — of the mutants actually exercised, all 31 were
  killed by an existing assertion; 0 survived.

Mutants were generated across `internal/domain/package`,
`internal/domain/station`, and `internal/domain/task` using the
`CONDITIONALS_NEGATION`, `CONDITIONALS_BOUNDARY`, `ARITHMETIC_BASE`, and
`INVERT_NEGATIVES` mutators (gremlins' defaults). `internal/domain/shared` is
pure value objects/constructors with no conditional branches for these
mutators to target, so it contributed no mutants.

## Survived mutants

None. Every mutant gremlins discovered was killed, so there is nothing to
triage this round — no equivalent mutants, no untested boundaries found. This
reflects the Stage 2 coverage work: the failing-path table-driven tests added
for at-most-once claim, capability mismatch, lease expiry, no-double-complete,
and SLAM weight-diversion happen to also pin down the exact boundary/negation
conditions gremlins mutates (e.g. `>` vs `>=` on `WeightTolerance`, `==` vs
`!=` on status checks, `&&`/`||` composition in `IsAvailable` /
`ExpireLeaseIfDue`).

If a future change to the domain layer introduces a survived mutant, treat it
per QUALITY.md Stage 4: add a test if it reveals an untested behavior, or
document why it's equivalent/not worth chasing if not.

## Mutation on every PR: every class-A package (wave 2, 2026-12-19)

`mutation-fast` (CI, every push / PR) now runs `make mutation-fast`, which loops `gremlins unleash` over
`MUTATION_FAST_PKGS` in the Makefile (one package per invocation; the single list): `./internal/domain/task`,
`./internal/domain/workbatch`, `./internal/domain/package`, `./internal/domain/station`,
`./internal/domain/consolidation`. Job timeout 15 -> 30 minutes. Thresholds unchanged (`.gremlins.yaml`, plain
numbers: efficacy 90.0, mutant coverage 90.0).

Measured locally with gremlins v0.6.0, the repo's `.gremlins.yaml`, a private `GOCACHE` and `go clean -testcache`
first. "Before" is origin/develop (4609745), "after" is this branch.

| Package | Before: killed / lived / not covered | Before: efficacy / coverage | After: killed / lived / not covered | After: efficacy / coverage | Local run |
|---|---|---|---|---|---|
| `internal/domain/task` | 159 / 1 / 7 | 99.38% / 95.81% | 161 / 0 / 6 | 100.00% / 96.41% | 4 min 6 s |
| `internal/domain/workbatch` | 24 / 0 / 0 | 100.00% / 100.00% | 24 / 0 / 0 | 100.00% / 100.00% | 16 s |
| `internal/domain/package` | 29 / 17 / 0 | 63.04% / 100.00% (below the gate) | 43 / 3 / 0 | 93.48% / 100.00% | 2 min 15 s |
| `internal/domain/station` | 3 / 0 / 0 | 100.00% / 100.00% | 3 / 0 / 0 | 100.00% / 100.00% | 2 s |
| `internal/domain/consolidation` | 1 / 0 / 0 | 100.00% / 100.00% | 1 / 0 / 0 | 100.00% / 100.00% | 1 s |
| `internal/domain/pathcatalog` (class B, not in the loop) | 10 / 0 / 0 | 100.00% / 100.00% | 10 / 0 / 0 | 100.00% / 100.00% | 6 s |
| `internal/domain/shared` (class B/D, not in the loop) | 205 / 0 / 0 | 100.00% / 100.00% | 205 / 0 / 0 | 100.00% / 100.00% | 3 min 9 s |

What moved the numbers:

- task: the LIVED `transport.go:177` (MarkTransportCompleted un-parking an AwaitingContainer task) dies in
  `TestTaskTransportModelProp`; the NOT COVERED `task.go:314` (`RehydrateTransfer`'s nil guard) is now covered by the
  work model's rehydrate round trip.
- package: gremlins runs the module ROOT package's tests for every mutant in `internal/domain/package` (the
  directory is `package`, the package name `pack`; see `domain_package_mutation_test.go`), so the package's own
  tests never see these mutants. All 14 LIVED in `own_container.go` (Dimensions.Valid, CaseLevel.activeAt,
  ResolveActiveCase's version tie-break, NewOwnContainerFromCase, WithOwnContainer) are killed by the new root
  anchors in `domain_package_owncontainer_mutation_test.go`. The first "before" run reported one of them TIMED OUT
  instead (64.44%); the re-run is the number above.

Remaining survivors (all equivalent, listed per the fleet rule):

| Package | file:line | Mutator | Why it is equivalent |
|---|---|---|---|
| package | `package.go:241` (`if deviation < 0`) | CONDITIONALS_BOUNDARY (`<` -> `<=`) | At `deviation == 0` the mutant negates 0 to -0; `-0 > WeightTolerance` is false exactly like `0 > WeightTolerance`. |
| package | `segregation.go:110` (`i <= 9`) | CONDITIONALS_BOUNDARY (`<=` -> `<`) | Skipping row 9 skips nothing: every cell `[9][j]` is still compared with `[j][9]` when `i = j`, and `[9][9]` equals itself. |
| package | `segregation.go:111` (`j <= 9`) | CONDITIONALS_BOUNDARY (`<=` -> `<`) | The mirror argument: `[i][9]` is still compared when `i = 9, j = i`. |
| task | `break.go:55-61` (6 mutants, NOT COVERED) | CONDITIONALS_* | The `case` expressions of a tagless `switch` in `NewCaseBreak`: Go's cover tool does not instrument them, so gremlins cannot see them covered (the tests do exercise every case). Removing the artefact needs an if-chain rewrite of production code, out of scope for this test-only PR. |

Survivors are judged at the CI depth: gremlins runs the tests at rapid's default 100 checks, and the model tests'
coverage twins are stable there (200 consecutive runs each).

## Equipment needs (ADR 0072, 2026-12-22)

`./internal/domain/equipmentneed` joins `MUTATION_FAST_PKGS` (the equipment-need derivation is pure domain logic
with a safety job: a missed need hands a high-level pallet move to a station without the truck). The same change
adds `Task.NeedLocations`, `Task.AddRequiredCapabilities` and `Task.ReleaseLease` to `internal/domain/task`.
Measured with gremlins v0.6.0 and the repo's `.gremlins.yaml`, a private `GOCACHE`:

| Package | Killed / lived / not covered | Efficacy / mutant coverage | Local run |
|---|---|---|---|
| `internal/domain/equipmentneed` | 7 / 0 / 0 | 100.00% / 100.00% | 15 s |
| `internal/domain/task` | 172 / 0 / 6 | 100.00% / 96.63% | 2 min 12 s |

The six `task` NOT COVERED mutants are the `break.go:55-61` ones listed above (unchanged). The thresholds in
`.gremlins.yaml` stay at 90.0: they are shared by every package in the loop, and the lowest measured package
(`package`, 93.48%) sets how far they can rise.

## Equipment wait episode (ADR 0079, 2026-12-26)

The sweep that reports a task waiting for equipment nobody holds adds the wait episode to `internal/domain/task`
(`NoteEquipmentWait`, `ReportEquipmentWait`, `EquipmentWaitDue`, `ClearEquipmentWaitSince`, and the end of the
episode in a claim, a release and a lease expiry). Measured with gremlins v0.6.0 and the repo's `.gremlins.yaml`
over every package of `make mutation-fast`:

| Package | Killed / lived / not covered | Efficacy / mutant coverage |
|---|---|---|
| `internal/domain/task` | 182 / 0 / 6 | 100.00% / 96.81% |
| `internal/domain/workbatch` | 24 / 0 / 0 | 100.00% / 100.00% |
| `internal/domain/package` | 43 / 3 / 0 (first run), 41 / 0 / 0 (second) | 93.48% / 100.00% (first run) |
| `internal/domain/station`, `consolidation`, `equipmentneed` | 3, 1, 7 / 0 / 0 | 100.00% / 100.00% |

The six `task` NOT COVERED mutants are still the `break.go:55-61` ones. `ReportEquipmentWait` guards its three
refusals with plain `if` statements: as a `switch` the case expressions were three NOT COVERED mutants, because the
coverage profile has no block of its own for a case expression. The thresholds in `.gremlins.yaml` are now plain
numbers, the lowest measured value minus 1: efficacy 92 (`package`, 93.48%) and mutant coverage 95 (`task`,
96.81%). The use case (`SweepEquipmentWaits`) is not in a gremlins package; its mutants were applied by hand, one at
a time, and every one was killed (no keyset progress, no page short-circuit, no locked re-read, clear never, batch
unbounded, shadow writes, missing unsorted, off not checked, among them).
