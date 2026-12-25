package ports

import (
	"context"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// EquipmentUnitStatus is what one equipment-management event says about the
// availability of a unit after a command (ADR 0074): its status and the
// producer's version of the unit. Every unit-scoped event carries both, and
// the events of one command carry the SAME version.
type EquipmentUnitStatus struct {
	UnitId string
	Site   string
	// Status is the unit's status as published (AVAILABLE, IN_USE,
	// AWAITING_INSPECTION, OUT_OF_SERVICE, CHARGING, or a token added later).
	Status string
	// Version orders the facts about one unit: the highest wins, an equal
	// version is a duplicate-safe fact, a lower one is ignored.
	Version int64
	// At is the producer's instant of the fact, kept for diagnosis only.
	At time.Time
}

// EquipmentSessionStart is one person signing on to one unit.
type EquipmentSessionStart struct {
	// SessionId is new for every sign-on: the same person signing on to the
	// same unit tomorrow is another session, never a replay.
	SessionId string
	UnitId    string
	// StationId is the station the person signed on at; empty when none was
	// given, in which case the session grants nothing at any station.
	StationId   string
	AssociateId string
	// Capabilities is the snapshot the unit held at sign-on, in this
	// context's vocabulary (access:, hu:, equip:).
	Capabilities shared.CapabilitySet
	StartedAt    time.Time
}

// EquipmentSessionEnd is the end of a session, whatever the reason.
type EquipmentSessionEnd struct {
	SessionId   string
	UnitId      string
	StationId   string
	AssociateId string
	EndedAt     time.Time
}

// EquipmentCopy is the write side of the local copy of equipment-management
// facts that decide what a station's occupant holds (ADR 0074). Every method
// reports whether the copy changed. Implementations must issue their write
// through the transaction bound to ctx by UnitOfWork (when there is one), so
// the processed-event claim and the copy write commit or roll back together.
type EquipmentCopy interface {
	// StartSession stores the open session. A sign-off that was applied
	// first leaves the session ended: starting it never reopens it.
	StartSession(ctx context.Context, rec EquipmentSessionStart) (changed bool, err error)
	// EndSession ends the session at rec.EndedAt. The first end wins. A
	// session that was never started is recorded as ended, without grants,
	// so a sign-on that arrives later cannot reopen it.
	EndSession(ctx context.Context, rec EquipmentSessionEnd) (changed bool, err error)
	// RecordUnitStatus stores the status and version of a unit unless the
	// copy already holds a higher version of it.
	RecordUnitStatus(ctx context.Context, rec EquipmentUnitStatus) (changed bool, err error)
}

// EquipmentUnitLookup is the read side of the unit status copy. A unit that
// was never heard of is ok == false with a nil error (it is usable, ADR 0074
// decision 6); a storage failure is an error.
type EquipmentUnitLookup interface {
	UnitStatusOf(ctx context.Context, unitId string) (status string, version int64, ok bool, err error)
}
