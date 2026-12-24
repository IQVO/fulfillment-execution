// Package layoutcopy is the local copy of the facility-layout facts that
// decide what equipment a task needs (ADR 0073, ADR 0072): the access profile
// of each aisle and the handling unit of each slot. It is written by the
// facility-layout consumer (through usecases.ApplyFacilityLayoutEvent, deduped
// on the CloudEvents id in the same transaction) and read, later, when a task
// is created. Nothing here calls facility-layout.
//
// Two implementations of one contract (repotest.RunLayoutCopy): PostgresStore
// (production, migration 0030) and MemoryStore (unit tests; the runtime
// binary never imports it).
package layoutcopy
