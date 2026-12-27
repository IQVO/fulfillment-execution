package ports

import (
	"context"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// EquipmentGrants is the read side of what equipment the person at a
// station holds right now (ADR 0072): the capabilities a unit they signed
// on to grants, in the shared vocabulary (access:, hu:, equip:) and nothing
// else. It is a local copy fed by events, never a call to a sibling
// context. The claim reads it once per claim and only when the equipment
// policy is not off.
//
// The grants belong to the OCCUPANT, not to the station: check-in and
// check-out publish no event, so a session left open by one person must
// grant nothing to the next person who checks in at the same station.
// Implementations therefore match on both ids and on the instant at.
type EquipmentGrants interface {
	// GrantsFor returns the union of the grants of every session of
	// occupant at stationId that is active at the instant at. An occupant
	// with no session gets an empty set, not an error.
	GrantsFor(ctx context.Context, stationId shared.StationId, occupant station.OccupantId, at time.Time) (shared.CapabilitySet, error)
}

// EquipmentClaimObserver records what the equipment rule did at claim time.
// Every method is a counter; a nil observer records nothing.
type EquipmentClaimObserver interface {
	// ClaimRefused counts a claim refused with equipment-required, by the
	// type of the task whose missing equipment was named (policy on).
	ClaimRefused(ctx context.Context, taskType task.Type)
	// ClaimWouldRefuse counts a claim that policy on would have refused
	// (policy shadow); the claim itself is answered as before.
	ClaimWouldRefuse(ctx context.Context, taskType task.Type)
	// GrantsReadFailed counts a failed grants read: the claim went on with
	// the registered capabilities only.
	GrantsReadFailed(ctx context.Context)
}

// EquipmentNeedsObserver records what the creation-time derivation did
// (ADR 0072 decision 5). Every method is a counter; a nil observer records
// nothing.
type EquipmentNeedsObserver interface {
	// NeedDerived counts one equipment need the derivation found for a new
	// task of that type while the policy is shadow: nothing was stamped.
	NeedDerived(ctx context.Context, taskType task.Type, need shared.Capability)
	// NeedsReadFailed counts a derivation that could not read a layout copy.
	// Under shadow the creation went on without it; under on it failed.
	NeedsReadFailed(ctx context.Context, taskType task.Type)
}

// EquipmentReleaseObserver records what the lease release did (ADR 0076). Every
// method is a counter; a nil observer records nothing. The reason is one of the
// shared.LeaseRelease* constants, a closed vocabulary; no station, unit,
// occupant or task id is ever passed.
type EquipmentReleaseObserver interface {
	// LeaseReleased counts a lease returned to the pool (policy on).
	LeaseReleased(ctx context.Context, taskType task.Type, reason string)
	// ReleaseWouldApply counts a lease policy on would have returned
	// (policy shadow); nothing was changed.
	ReleaseWouldApply(ctx context.Context, taskType task.Type, reason string)
}

// EquipmentWaitObserver records what the equipment wait sweep did (ADR 0079).
// Every method is a counter; a nil observer records nothing. No site, task,
// station or unit id is ever passed.
type EquipmentWaitObserver interface {
	// WaitReported counts a task reported as waiting for equipment nobody
	// holds (policy on), by task type.
	WaitReported(ctx context.Context, taskType task.Type)
	// WaitWouldReport counts a task policy on would consider stalled right
	// now, counted under shadow (nothing was stored or published).
	WaitWouldReport(ctx context.Context, taskType task.Type)
}
