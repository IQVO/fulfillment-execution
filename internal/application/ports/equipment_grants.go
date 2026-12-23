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
