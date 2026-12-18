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
| `TestTaskLeaseLifecycleProp` | `internal/domain/task` | TestTaskLeaseLifecycleProp drives one task through random Claim / RenewLease / Complete / VerifyHeldBy / ExpireLeaseIfDue calls by random stations at random times and checks it against the lease model: a task is never held by two  |
| `TestSegregationMatrixSymmetricProp` | `internal/domain/package` | TestSegregationMatrixSymmetricProp: incompatibility between two DOT hazard classes does not depend on which one was scanned first, and anything outside 1..9 (no class, unknown class) is never incompatible with anything. |
| `TestPackageLifecycleProp` | `internal/domain/package` | TestPackageLifecycleProp drives a package through random ScanItemWithClass / Seal / Weigh calls: items are accepted only while OPEN and never when their hazard class is incompatible with one already inside, an empty package cannot |

## Not covered, and why

- `InterleavingHintConsumer`, `PackLevelConsumer`, `ProductClassifiedConsumer` and `MaterialFlowConsumer` are fuzzed through `Handle` only; their `Run` loops (fetch/commit/DLQ) are covered by the existing fake-reader tests and the testcontainers integration tests.
- The use-case layer behind the consumers runs over the real in-memory repositories, not never-failing fakes (the use cases are concrete types), so a repository failure path is not fuzzed.
- Task aggregate: only the claim/lease core (Claim, RenewLease, Complete, VerifyHeldBy, ExpireLeaseIfDue, IsAvailable, IsCPTMissed) is modelled; RELOCATE/REPLENISH confirmation, pick scans, case break and the transport state machine keep example tests only.
- `internal/domain/shared/gs1` is a byte-identical copy of the template's package (checksum test), so its new fuzz/property tests live in `internal/domain/shared`.
- Database-backed behaviour: integration tests (testcontainers) cover it.

## Findings

- A2A `decodeStrict` accepted a stray closing bracket (`{}}`): `dec.More()` is false before `}`/`]`. Fixed in `internal/adapters/inbound/a2a/skills.go` (second token must be EOF); regression covered by `FuzzDecodeStrictAcceptsOnlyOneJSONValue` seeds. No other bug found by the targets above.

## Observations (behavior recorded, not changed)

- `WorkReleased` consumer (`Consumer.HandleMessage`/`Handle`): deterministic payload violations (unknown `path_id`, an invalid transfer/relocation/replenishment/pick/case-break block, undecodable `data`) come back as plain, unclassified errors; only a non-CloudEvent wraps `cloudevents.ErrNotCloudEvent`. `Run` dead-letters them anyway, but an unknown `path_id` is first retried 3 times with backoff inside `Handle`. `FuzzWorkReleasedHandleMessage` therefore allows any error and instead pins the replay contract: a refused message creates no task and leaves its CloudEvents id unclaimed, an applied one creates at most one task and a redelivery is a no-op.
- `AnalyticsConsumer.HandleMessage` claims the CloudEvents id (`MarkProcessed`) before it decodes `data` and applies the projection. An undecodable `data` of a projecting type is returned as `analytics: decode data: ...` (not `ErrNotCloudEvent`, so `Run` logs it at ERROR instead of WARN) and the id stays claimed; a projection failure after the claim is not rolled back either. The fuzz oracle allows exactly nil, `ErrNotCloudEvent` and the `analytics: decode data` error.
- `InterleavingHint`, `PackLevel` and `ProductClassified` consumers retry forever until `Handle` returns nil, so for them every outcome with working fakes must be nil; the fuzz targets enforce that (invalid payloads are logged and skipped, never returned).
- MCP `complete_task` treats `quantity: 0` as absent (the input is an `int` with `omitempty`) and rejects only negatives, while the A2A `complete_task` skill and the REST DTO reject an explicit `quantity: 0` (`quantity must be at least 1`). `FuzzCompleteTaskArgs` (mcp) pins the MCP behavior as it is.
