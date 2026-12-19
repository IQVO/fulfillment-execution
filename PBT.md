# Property-based and fuzz tests

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md`. Run: `make prop` (rapid, 1000 checks), `make fuzz-smoke` (every `Fuzz*`, 10s each).

## Fuzz targets (Go native fuzzing)

| Target | Package | Contract |
|---|---|---|
| `FuzzDecodeStrictAcceptsOnlyOneJSONValue` | `internal/adapters/inbound/a2a` | FuzzDecodeStrictAcceptsOnlyOneJSONValue: any bytes either decode or are rejected; an accepted document is one JSON value (trailing data, including a stray closing bracket, is never accepted), or empty (documented: an absent docume |
| `FuzzParseSkillRequest` | `internal/adapters/inbound/a2a` | FuzzParseSkillRequest: any text part either becomes a request that names a skill, or a 400 malformed-skill-request problem; never a panic, never a request without a skill. |
| `FuzzCompleteTaskArgs` | `internal/adapters/inbound/a2a` | FuzzCompleteTaskArgs: against an empty task store no argument document can complete a task: the answer is always a problem, and only ever 400 (bad arguments) or 404 (no such task), never the 500 internal-error fallback. |
| `FuzzParseProcessPath` | `internal/adapters/inbound/a2a` | FuzzParseProcessPath: an accepted path is one of the six queue paths and round-trips; every other string is refused with the zero value. |
| `FuzzCompleteTaskArgs` | `internal/adapters/inbound/mcp` | FuzzCompleteTaskArgs: against an empty task store no tool argument can complete a task. A well-formed call (both ids set, quantity not negative) reaches the use case and is refused as "task not found"; everything else is refused b |
| `FuzzParseProcessPath` | `internal/adapters/inbound/mcp` | FuzzParseProcessPath: an accepted path is one of the six queue paths and round-trips; every other string is refused with the zero value. |
| `FuzzFindClaimableWorkPath` | `internal/adapters/inbound/mcp` | FuzzFindClaimableWorkPath: the queue read tool refuses exactly the strings parseProcessPath refuses, and on an empty store answers an accepted one with zero candidates and no best task. |
| `FuzzContainsNULAgreesWithJSONStrings` | `internal/adapters/inbound/http` | FuzzContainsNULAgreesWithJSONStrings: containsNUL never panics on any bytes, and for a JSON string it agrees with the string itself (raw NUL byte or the \u0000 escape found; an escaped backslash followed by "u0000" is not a NUL). |
| `FuzzDecodeCursor` | `internal/adapters/inbound/http/page` | FuzzDecodeCursor: any string is either rejected with ErrInvalidCursor or decodes to a position with a non-empty id that re-encodes to a cursor decoding to the same position. |
| `FuzzLimitAndCursorQuery` | `internal/adapters/inbound/http/page` | FuzzLimitAndCursorQuery: any raw query string never panics the query readers, and Limit only ever returns a value inside 1..MaxLimit. |
| `FuzzConsumersHandleEventData` | `internal/adapters/inbound/kafka` | FuzzConsumersHandleEventData: a well-formed CloudEvent envelope of any known type around ANY data payload never panics a consumer, and only the classified poison errors of the dead-lettering consumers may come back. |
| `FuzzConsumersHandleRawMessage` | `internal/adapters/inbound/kafka` | FuzzConsumersHandleRawMessage: any bytes at all on the topic never panic a consumer; a non-CloudEvent is skipped (nil) by the retrying consumers and classified ErrNotCloudEvent by the dead-lettering one. |
| `FuzzAnalyticsHandleMessage` | `internal/adapters/inbound/kafka` | FuzzAnalyticsHandleMessage: any bytes never panic the projector, and the only error is the one Run logs and skips: ErrNotCloudEvent, or an undecodable data payload of a projecting type. |
| `FuzzWorkReleasedHandleMessage` | `internal/adapters/inbound/kafka` | FuzzWorkReleasedHandleMessage: any bytes never panic the WorkReleased consumer, and its outcome is replay-safe: a refused message creates no task and leaves its CloudEvents id unclaimed (a redelivery is refused again, not swallowe |
| `FuzzParseStatuses` | `internal/domain/workbatch` | FuzzParseStatuses: both parsers accept only their exact canonical constants. |
| `FuzzParseIdentifiers` | `internal/domain/shared` | FuzzParseIdentifiers: whatever string arrives, the GTIN/GLN/SSCC parsers never panic; an accepted one is canonical with a valid check digit and re-parses to the same value; a refused one is the zero value with the typed error. |
| `FuzzSiteOfLocationCode` | `internal/domain/shared` | FuzzSiteOfLocationCode: any string is refused with ("", false) or has exactly seven non-empty "-"-separated segments and yields the first as its site; a code rebuilt from that site parses back to it. |
| `FuzzParseScan` | `internal/domain/shared/gs1` | FuzzParseScan: whatever a scanner (or an attacker) sends, the parser must not panic, and a successful parse must satisfy the structural rules the callers rely on. |
| `FuzzParseEnums` | `internal/domain/task` | FuzzParseEnums: every string parser of the task package accepts only its exact canonical constants; ParseOrderSite accepts exactly ^[A-Z0-9]*$ and echoes it. |
| `FuzzParseStatus` | `internal/domain/package` | FuzzParseStatus: only the four canonical statuses are accepted and returned unchanged. |

## Properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestIsBlankPerContractProp` | `internal/adapters/inbound/a2a` | TestIsBlankPerContractProp: a string is blank for the REST contract's `pattern: '\S'` exactly when every character is ECMA-262 white space, whatever Unicode spaces (U+00A0, U+FEFF, U+2000..200A, U+3000 ...) and look-alike non-spac |
| `TestCursorRoundTripProp` | `internal/adapters/inbound/http/page` | TestCursorRoundTripProp: Decode(Encode(p)) == p for every position with a non-empty id. |
| `TestPagesConcatenateToTheFullListProp` | `internal/adapters/inbound/http/page` | TestPagesConcatenateToTheFullListProp: walking a keyset-ordered collection page by page returns every row once, in order, never more than `limit` per page, and ends on a page without a cursor. |
| `TestLimitProp` | `internal/adapters/inbound/http/page` | TestLimitProp: Limit accepts exactly the integers 1..MaxLimit and rejects everything else. |
| `TestMod10DetectsSingleDigitErrorsProp` | `internal/domain/shared` | TestMod10DetectsSingleDigitErrorsProp: the check digit exists to catch typos, so every valid identifier turns invalid when any one digit is changed (mod-10 GS1 weights 1 and 3 are both coprime to 10), while appending the computed  |
| `TestSegregationMatrixSymmetricProp` | `internal/domain/package` | TestSegregationMatrixSymmetricProp: incompatibility between two DOT hazard classes does not depend on which one was scanned first, and anything outside 1..9 (no class, unknown class) is never incompatible with anything. |

## Model-based coverage (wave 2)

> Fleet rule sections 1-2 (Hughes "How to Specify It!", Hebert PropEr ch. 9). Every class-A package has a model-based
> rapid test with an independent model, one action per command including the illegal ones (`errors.Is` + nothing
> changed), postconditions on every return value and error, an invariant action with a persisted-shape round trip,
> and a `...PropCoverage` twin that asserts every action ran and every non-initial state was reached at rapid's
> default 100 checks (the depth gremlins runs). All names contain `Prop`, so `make prop` runs them at 1000 checks.

| Package | Class | Tests | Notes |
|---|---|---|---|
| `internal/domain/task` | A (Task aggregate) | `TestTaskWorkModelProp` + `...Coverage` (upgraded, replaces wave 1's `TestTaskLeaseLifecycleProp`), `TestTaskTransportModelProp` + `...Coverage` (new) | Work model: 9 work types (plain PICK, PICK with an EACH / CASE plan, PACK, RELOCATE / ASSIGN / VACATE, REPLENISH, BREAK_CASE) x Claim, RenewLease, Complete, CompleteRelocation, CompleteReplenishment, ConfirmPickScan, AuthorizeCaseBreak, CompleteCaseBreak, VerifyHeldBy, ExpireLeaseIfDue, StartWork; invariant compares lease, availability, CPT miss, claim / work-start / duration base, picked eaches, recorded results, and `RehydrateTransfer(...).With*(...)` of every getter (deep-equal). Transport model: MarkTransportRequested / Accepted / ContainerArrived / Completed / Failed / Rejected, NextAttempt (per-leg budget 1..3), BeginReturnLeg, EnterAwaitingContainer, Claim, Complete; invariant checks the whole `Transport`, `LegAttempt`, `RequestIDFor`, that a parked task is never available, and the `WithTransport` restore. |
| `internal/domain/workbatch` | A (WorkBatch aggregate) | `TestWorkBatchModelProp` + `...Coverage` (new) | Form from random candidates (size 0..5 vs maximum, missing pick face, foreign band, hazard 2/3 conflict, tied ranks, optional formation clock) against a refusal table in stop order; then CompleteMember / DetachMember on members and a stranger; invariant compares every getter and `Rehydrate` of the getters. Observations O-1, O-2. |
| `internal/domain/package` | A (Package aggregate) + B (segregation matrix, `ResolveActiveCase`) | `TestPackageModelProp` + `...Coverage` (upgraded, replaces wave 1's `TestPackageLifecycleProp`), `TestWeighDecimalBoundaryIsFloatSensitive`, wave 1's `TestSegregationMatrixSymmetricProp`; root anchors `domain_package_owncontainer_mutation_test.go` (new) | Model keeps its own conflict pairs (classes 0,1,2,3,9) instead of the package matrix, the SKU list in order, the fragile / gift-wrap hints and the own container; ScanItemWithClass, ScanItem, Seal, Weigh, WithOwnContainer; sort lane hazmat > fragile > standard; `Rehydrate(...).RestoreOwnContainer(...)` round trip. Observations O-3, O-4. |
| `internal/domain/station` | A (Station aggregate) | `TestStationModelProp` + `...Coverage` (new) | CheckIn (duplicate / empty occupant), CheckOut, SetLocationCode, CanAccept / ValidateAccept against a linear subset scan; `RehydrateWithLocation` round trip. |
| `internal/domain/consolidation` | A (OrderConsolidation) | `TestOrderConsolidationModelProp` + `...Coverage` (new) | RecordArrival with known, repeated and unknown lines (duplicates in the required list too), HasArrived; IsComplete = every required line arrived; `Rehydrate` round trip. |
| `internal/domain/pathcatalog` | B (lookup policy) | `TestLookupMatchesNaiveOracleProp`, `TestCatalogueIdsAndIsolationProp` (new) | Reference oracle: cut the id at every `-`, longest declared cut wins, first declared on a tie; `Ids` order and the defensive copy in `New`. |
| `internal/domain/shared` | B (value objects) + D (parsers) | `TestCapabilitySetHasAllIsSubsetProp`, `TestCPTOrderProp`, `FuzzSiteOfLocationCode` (new); wave 1's `FuzzParseIdentifiers`, `TestMod10DetectsSingleDigitErrorsProp` | Subset oracle + identity / transitivity laws; CPT order = instant order; location-code site parser with a rebuild round trip. |
| `internal/domain/shared/gs1` | D | wave 1's `FuzzParseScan` | Byte-identical template copy: new tests go in `internal/domain/shared`. |
| `internal/application/usecases` | service | `TestTaskPoolServiceModelProp` + `...Coverage` (new) | ApplyWorkReleased, ClaimNext, RenewLease, CompleteTask, ExpireLeases over the memory repositories, the publisher teed through the real `kafka.Publisher.Encode` and `cloudevents.Decode`: the WorkReleased CloudEvents id is the idempotency key (redelivery = nil, no second task, no event; an unknown path creates nothing and leaves the id unclaimed), claims follow CPT then id, a replayed completion is `ErrAlreadyCompleted` with no second TaskCompleted, and every domain event plus every wire message (type suffix, subject, count, unique ids) is the predicted one. |

Why the task models use an explicit loop: a uniform `t.Repeat` over 12 commands rarely carries a RELOCATE or CASE
pick through claim, scans and its own confirmation (or a transport through repeated failures to exhaustion) inside
100 checks. `model_loop_test.go` runs 5-80 weighted steps with an `advance` command that executes the real next
happy-path command under the same postconditions; the coverage twins passed 200 consecutive runs
(`go test -run Coverage -count=200`).

Wave-1 audit: `TestTaskLeaseLifecycleProp` had illegal commands and `errors.Is`, but no coverage assertion, a
capability oracle that called `CapabilitySet.HasAll` (the code under test), no Restore check, and only the lease core.
`TestPackageLifecycleProp` asked the package's own matrix for conflicts, compared counts instead of contents, had no
ScanItem / WithOwnContainer / fragile lane, no Restore check and no coverage assertion. Both were replaced.

REST `Idempotency-Key` replay is not in the service model: `RequireIdempotencyKey` needs a real `pgxpool.Pool`
(no in-memory store exists), so its replay contract stays with `idempotency_integration_test.go` and the other
testcontainers suites.

Hand mutations (fleet rule section 6): 23 hand-made mutants (one inverted or removed guard per new property, e.g.
CheckIn returning the wrong error, an unknown line accepted, a re-detach bumping the version, compartments off by one,
the fragile lane keyed on gift wrap, own container accepted after SEAL, StartWork not write-once, CASE scans counted
as eaches, scanned bins not compared, case break completed without the claim rule, LegBase reset, late acceptance
ignored, completion not unparking, ArrivedAtStation accepted for parking, TaskClaimed timestamp, WorkReleased
redelivery re-applied, TaskAvailable dropped on expiry, renewal not saved, prefix without separator, catalogue
aliasing, empty location segment, HasAll ignoring a miss) were each killed with a shrunk counterexample via
`go test -overlay`, then discarded.

### Observations (wave 2, recorded, not changed)

- O-1 `WorkBatch.DetachMember` on a COMPLETED member of a still-open batch is accepted: the member turns DETACHED and
  the version moves. `ExpireLeases` cannot reach it today (a completed task holds no lease), so the model pins it as
  is. Owner decision: refuse it (`ErrMemberAlreadyCompleted`) or keep it.
- O-2 `WorkBatch.DetachMember`'s doc says a repeated detach is "an idempotent no-op ... never an error", but once the
  last detach ABANDONED the batch, a repeat returns `ErrBatchNotOpen` (the fallback loop after `member()` is dead
  code). The use case only loads OPEN batches, so it is unreachable; the model pins the code. Owner decision: fix the
  doc or the code.
- O-3 `Package.Weigh` compares float64 kilograms: a deviation of exactly the tolerance written in decimals is not always
  inside it (1.00 vs 1.05 is 0.05000000000000004 and diverts; 0.10 vs 0.15 labels). Pinned by
  `TestWeighDecimalBoundaryIsFloatSensitive`. Owner decision: compare in grams / with an epsilon, or keep.
- O-4 gremlins v0.6.0 picks the `go test` target by walking up from the mutated file until a directory ends with the
  file's package NAME. `internal/domain/package` declares `pack`, so every mutant there runs the module root's tests,
  never the package's own (the existing `domain_package_mutation_test.go` explains it). The model test runs under
  `make test` / `make prop`; the mutation gate is held by root anchors, now also for `own_container.go`.

## Not covered, and why

- `InterleavingHintConsumer`, `PackLevelConsumer`, `ProductClassifiedConsumer` and `MaterialFlowConsumer` are fuzzed through `Handle` only; their `Run` loops (fetch/commit/DLQ) are covered by the existing fake-reader tests and the testcontainers integration tests.
- The use-case layer behind the consumers runs over the real in-memory repositories, not never-failing fakes (the use cases are concrete types), so a repository failure path is not fuzzed.
- Task aggregate: since wave 2 every command is modelled (see "Model-based coverage" below); only the read helpers `Placement`/`PriorityBand`/`RequiredCapabilityNames` keep example tests.
- `internal/domain/shared/gs1` is a byte-identical copy of the template's package (checksum test), so its new fuzz/property tests live in `internal/domain/shared`.
- Database-backed behaviour: integration tests (testcontainers) cover it.

## Findings

- A2A `decodeStrict` accepted a stray closing bracket (`{}}`): `dec.More()` is false before `}`/`]`. Fixed in `internal/adapters/inbound/a2a/skills.go` (second token must be EOF); regression covered by `FuzzDecodeStrictAcceptsOnlyOneJSONValue` seeds. No other bug found by the targets above.

## Observations (behavior recorded, not changed)

- `WorkReleased` consumer (`Consumer.HandleMessage`/`Handle`): deterministic payload violations (unknown `path_id`, an invalid transfer/relocation/replenishment/pick/case-break block, undecodable `data`) come back as plain, unclassified errors; only a non-CloudEvent wraps `cloudevents.ErrNotCloudEvent`. `Run` dead-letters them anyway, but an unknown `path_id` is first retried 3 times with backoff inside `Handle`. `FuzzWorkReleasedHandleMessage` therefore allows any error and instead pins the replay contract: a refused message creates no task and leaves its CloudEvents id unclaimed, an applied one creates at most one task and a redelivery is a no-op.
- `AnalyticsConsumer.HandleMessage` claims the CloudEvents id (`MarkProcessed`) before it decodes `data` and applies the projection. An undecodable `data` of a projecting type is returned as `analytics: decode data: ...` (not `ErrNotCloudEvent`, so `Run` logs it at ERROR instead of WARN) and the id stays claimed; a projection failure after the claim is not rolled back either. The fuzz oracle allows exactly nil, `ErrNotCloudEvent` and the `analytics: decode data` error.
- `InterleavingHint`, `PackLevel` and `ProductClassified` consumers retry forever until `Handle` returns nil, so for them every outcome with working fakes must be nil; the fuzz targets enforce that (invalid payloads are logged and skipped, never returned).
- MCP `complete_task` treats `quantity: 0` as absent (the input is an `int` with `omitempty`) and rejects only negatives, while the A2A `complete_task` skill and the REST DTO reject an explicit `quantity: 0` (`quantity must be at least 1`). `FuzzCompleteTaskArgs` (mcp) pins the MCP behavior as it is.

- cloudevents.Decode tolerates member order and numbers beyond float64 inside `data` (harness-template decision 0003): the SDK failed the envelope, dropped the members after `data` or cut `data` short, so a valid event was rejected as not-a-CloudEvent. `cloudevents_order_test.go` pins it.
