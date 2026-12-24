package ports

import (
	"context"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/equipmentneed"
)

// AisleAccessRecord is this context's local copy of one facility-layout
// AisleAccessProfileDeclared occurrence (ADR 0073): the FULL state of an
// aisle's access profile, a default class and/or a class per level, never a
// delta. Declaring the profile again replaces the row; a record carrying
// neither field means the profile was cleared and the row goes away.
type AisleAccessRecord struct {
	AisleId  string
	SiteCode string
	// AccessClass is the aisle's default class, empty when the aisle has none.
	AccessClass string
	// LevelAccess is the class of single levels keyed by the EXACT level
	// segment of a location code ("06"), empty when no level is named.
	LevelAccess map[string]string
	// DeclaredAt is the instant the producer declared the profile. It orders
	// the occurrences of one aisle: an older one never replaces a newer one.
	DeclaredAt time.Time
}

// Cleared reports whether the record carries neither a default class nor a
// level: the producer cleared the profile.
func (r AisleAccessRecord) Cleared() bool {
	return r.AccessClass == "" && len(r.LevelAccess) == 0
}

// SlotHandlingUnitRecord is the handling unit one slot takes (EACH, CASE or
// PALLET) as of the instant At, from LocationSlotRegistered or
// LocationSlotHandlingUnitDeclared.
type SlotHandlingUnitRecord struct {
	LocationCode string
	HandlingUnit string
	At           time.Time
}

// LayoutCopy is the write side of the local copy of facility-layout facts
// (ADR 0073). Every method applies an occurrence only when it is not older
// than what the copy already holds for that key (the producer orders one key
// on one partition; the guard keeps a straggler from undoing a newer fact),
// and reports whether the copy changed. Implementations must issue their
// write through the transaction bound to ctx by UnitOfWork (when there is
// one), so the processed-event claim and the copy write commit or roll back
// together.
type LayoutCopy interface {
	// ReplaceAisleAccess replaces the row of rec.AisleId with rec, or deletes
	// it when rec.Cleared().
	ReplaceAisleAccess(ctx context.Context, rec AisleAccessRecord) (changed bool, err error)
	// SetSlotHandlingUnit stores the slot's handling unit.
	SetSlotHandlingUnit(ctx context.Context, rec SlotHandlingUnitRecord) (changed bool, err error)
	// RemoveSlot deletes the slot's row (the slot was decommissioned at at).
	RemoveSlot(ctx context.Context, locationCode string, at time.Time) (changed bool, err error)
}

// AisleAccessLookup is the read side of the aisle access copy, used by the
// creation-time derivation (ADR 0072). A miss (no profile declared, or it was
// cleared) is ok == false with a nil error and means "no requirement"; a
// storage failure is an error, never a silent miss, because an unconstrained
// equipment task is the unsafe outcome.
type AisleAccessLookup interface {
	AccessProfileOf(ctx context.Context, aisleId string) (profile equipmentneed.AisleProfile, ok bool, err error)
}

// SlotHandlingUnitLookup is the read side of the slot handling-unit copy,
// with the same miss and error semantics as AisleAccessLookup.
type SlotHandlingUnitLookup interface {
	HandlingUnitOf(ctx context.Context, locationCode string) (unit string, ok bool, err error)
}
