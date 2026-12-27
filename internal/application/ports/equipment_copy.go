package ports

import (
	"context"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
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

// EquipmentSessions is the read side of the session copy the lease release
// needs (ADR 0076): which stations are affected when a unit stops granting or a
// session ends. Both reads see the writes of the unit of work bound to ctx.
type EquipmentSessions interface {
	// StationsWithOpenSessionOn returns the distinct stations that hold an
	// OPEN session on the unit, in ascending id order; sessions with no
	// station are not counted (they grant nothing anywhere). An unknown unit
	// is an empty result and a nil error.
	StationsWithOpenSessionOn(ctx context.Context, unitId string) ([]shared.StationId, error)
	// StationOfSession returns the station the session is held at, ended or
	// not. ok is false (with a nil error) for a session this copy never
	// heard of and for one with no station.
	StationOfSession(ctx context.Context, sessionId string) (stationId shared.StationId, ok bool, err error)
}

// EquipmentActiveSession is one session an occupant has open at a station, as
// the station equipment read shows it (ADR 0078): the session, its unit, the
// capabilities the unit held at sign-on and the status of the unit now.
type EquipmentActiveSession struct {
	SessionId string
	UnitId    string
	StartedAt time.Time
	// Capabilities is the sign-on snapshot, in this context's vocabulary.
	Capabilities shared.CapabilitySet
	// UnitStatus is the status of the unit as published; it means nothing
	// when UnitKnown is false (the copy has no status row for the unit yet).
	UnitStatus string
	UnitKnown  bool
}

// Usable reports whether the unit lends this session's capabilities: it has
// no status row yet, or its status grants (EquipmentStatusGrants). It is the
// same rule the copy's GrantsFor applies, so the usable sessions' capabilities
// are exactly what GrantsFor returns.
func (s EquipmentActiveSession) Usable() bool {
	return !s.UnitKnown || EquipmentStatusGrants(s.UnitStatus)
}

// EquipmentActiveSessions is the read side the station equipment answer needs
// (ADR 0078), over the same copy as EquipmentGrants and with the same match:
// station AND occupant equal, started_at <= at < ended_at (open means no end).
// It lists the sessions whether or not their unit is usable; Usable tells.
type EquipmentActiveSessions interface {
	// ActiveSessionsOf returns the sessions of occupant at stationId active
	// at the instant at, ordered by start and then session id. An occupant
	// with no session gets an empty, non-nil list and no error. The result
	// is a copy the caller may change.
	ActiveSessionsOf(ctx context.Context, stationId shared.StationId, occupant station.OccupantId, at time.Time) ([]EquipmentActiveSession, error)
}

// EquipmentStatusGrants reports whether a unit of that status lends the
// capabilities of its sessions: only AVAILABLE and IN_USE do (ADR 0074 decision
// 7). It is the ONE definition: the copy adapters grant by it and the lease
// release (ADR 0076) releases by it, so the two can never disagree about which
// statuses count as the equipment going away. A unit with no status row is
// usable and never reaches this function.
func EquipmentStatusGrants(status string) bool { return status == "AVAILABLE" || status == "IN_USE" }

// EquipmentSiteGrants is the read side of what equipment a SITE holds right now
// (ADR 0079): the stall sweep asks whether anyone at the site could do a task
// that needs it, not whether one particular station can.
type EquipmentSiteGrants interface {
	// GrantsAtSite returns the union of the capabilities of every session
	// open at the instant at (started_at <= at, no end or at < ended_at)
	// on a usable unit whose site is site (case-sensitive; the unit's site,
	// the session records none), whatever its station or occupant. A usable
	// unit is one ports.EquipmentStatusGrants accepts. A session whose
	// unit has no row cannot be placed at a site and is not counted. A site
	// with no such session is an empty non-nil set, not an error.
	GrantsAtSite(ctx context.Context, site string, at time.Time) (shared.CapabilitySet, error)
}
