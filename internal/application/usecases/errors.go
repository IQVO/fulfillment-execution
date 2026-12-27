// Package usecases implements the application layer: one struct per use
// case, depending only on the domain and on ports.
package usecases

import "errors"

// ErrTaskNotFound is returned when a referenced task does not exist.
var ErrTaskNotFound = errors.New("usecases: task not found")

// ErrStationNotFound is returned when a referenced station does not exist.
var ErrStationNotFound = errors.New("usecases: station not found")

// ErrPackageNotFound is returned when a referenced package does not exist.
var ErrPackageNotFound = errors.New("usecases: package not found")

// ErrStationNotCheckedIn is returned by ClaimNext and FormWorkBatch when
// the claim rule is on (CLAIM_REQUIRES_CHECKIN, ADR 0071) and nobody is
// checked in at the claiming station: work is claimed only at a station
// someone occupies. The pool is not read and nothing is claimed.
var ErrStationNotCheckedIn = errors.New("usecases: station has no checked-in occupant")

// ErrNoClaimableTask is returned by ClaimNext when the pool has no pending
// task the station is certified/equipped for.
var ErrNoClaimableTask = errors.New("usecases: no claimable task for station capabilities")

// ErrWrongTaskType is returned when a use case is invoked against a task of
// the wrong type (e.g. sealing a package against a Pick task).
var ErrWrongTaskType = errors.New("usecases: wrong task type for this operation")

// ErrStationLocationNotWorkCenter is returned by RegisterStation when a
// supplied locationCode resolves (KNOWN, per facility-layout) to a role
// other than WorkCenter — see ADR-0024.
var ErrStationLocationNotWorkCenter = errors.New("usecases: station location does not resolve to a WorkCenter")

// ErrRelocationMoveMissing is returned by ApplyWorkReleased when work
// released on the RELOCATE path carries no relocation move (ADR 0047): the
// task could never be completed into a usable TaskCompleted, so the release
// is rejected (and dead-lettered by the consumer).
var ErrRelocationMoveMissing = errors.New("usecases: RELOCATE work released without a relocation move")

// ErrRelocationMoveOnOtherPath is returned by ApplyWorkReleased when a
// relocation move arrives on a path other than RELOCATE (ADR 0047).
var ErrRelocationMoveOnOtherPath = errors.New("usecases: relocation move released on a non-RELOCATE path")

// ErrReplenishmentMoveMissing is returned by ApplyWorkReleased when work
// released on the REPLENISH path carries no replenishment move (ADR 0050):
// the task could never be completed into a usable TaskCompleted, so the
// release is rejected (and dead-lettered by the consumer).
var ErrReplenishmentMoveMissing = errors.New("usecases: REPLENISH work released without a replenishment move")

// ErrReplenishmentMoveOnOtherPath is returned by ApplyWorkReleased when a
// replenishment move arrives on a path other than REPLENISH (ADR 0050).
var ErrReplenishmentMoveOnOtherPath = errors.New("usecases: replenishment move released on a non-REPLENISH path")

// ErrPickPlanOnOtherPath is returned by ApplyWorkReleased when a pick plan
// arrives on a path other than PICK (ADR 0054).
var ErrPickPlanOnOtherPath = errors.New("usecases: pick plan released on a non-PICK path")

// ErrCaseBreakMissing is returned by ApplyWorkReleased when work released on
// the BREAK_CASE path carries no case break (ADR 0054): the task could never
// be completed, so the release is rejected (and dead-lettered).
var ErrCaseBreakMissing = errors.New("usecases: BREAK_CASE work released without a case break")

// ErrCaseBreakOnOtherPath is returned by ApplyWorkReleased when a case break
// arrives on a path other than BREAK_CASE (ADR 0054).
var ErrCaseBreakOnOtherPath = errors.New("usecases: case break released on a non-BREAK_CASE path")

// ErrCountWorkMismatch: the COUNT path without a count block, or a count block
// on another path (ADR 0081).
var ErrCountWorkMismatch = errors.New("usecases: a count block and the COUNT path must come together")

// ErrCountTasksOff: COUNT work released while COUNT_TASKS_MODE is off.
var ErrCountTasksOff = errors.New("usecases: COUNT work released while COUNT_TASKS_MODE is off")
