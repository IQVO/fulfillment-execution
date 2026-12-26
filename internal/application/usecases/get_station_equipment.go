package usecases

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// StationEquipmentSession is one unit the occupant signed on to at the
// station and is still signed on to (ADR 0078).
type StationEquipmentSession struct {
	SessionId string
	UnitId    string
	StartedAt time.Time
}

// StationEquipmentGrant is a session whose unit is usable and so lends its
// capabilities, sorted.
type StationEquipmentGrant struct {
	SessionId    string
	UnitId       string
	Capabilities []string
}

// StationEquipment is the answer of GetStationEquipment. Every list is
// non-nil. Opaque ids and capability strings only.
type StationEquipment struct {
	StationId shared.StationId
	// OccupantId is empty when nobody is checked in.
	OccupantId string
	// Policy is the configured mode, never empty: off when unset.
	Policy     EquipmentMode
	Registered []StationEquipmentSession
	Granted    []StationEquipmentGrant
	// Effective is the equipment capabilities (access:, hu:, equip:) of the
	// union the claim matches against, sorted.
	Effective []string
}

// GetStationEquipment is the read of what the person at a station holds right
// now (ADR 0078): from the local copies only, publishing and writing nothing.
// The zero value of Equipment is policy off, which reads nothing from the copy.
type GetStationEquipment struct {
	Stations ports.StationRepo
	// Equipment is the same wiring ClaimNext runs: the policy and the grants
	// port the effective set is computed from.
	Equipment EquipmentClaims
	// Sessions lists the occupant's active sessions; nil means none.
	Sessions ports.EquipmentActiveSessions
	Clock    ports.Clock
	Logger   *slog.Logger
}

// Execute returns the equipment of the station, or ErrStationNotFound. A copy
// that cannot be read is an error: unlike a claim, which falls back to the
// registered capabilities so legacy work goes on, an answer that left out
// grants it could not read would say that nothing is granted.
func (uc *GetStationEquipment) Execute(ctx context.Context, stationId shared.StationId) (*StationEquipment, error) {
	st, err := uc.Stations.FindById(ctx, stationId)
	if err != nil {
		return nil, err
	}
	if st == nil {
		return nil, ErrStationNotFound
	}
	out := &StationEquipment{
		StationId: stationId, Policy: EquipmentOff,
		Registered: []StationEquipmentSession{}, Granted: []StationEquipmentGrant{}, Effective: []string{},
	}
	if occ := st.Occupant(); occ != nil {
		out.OccupantId = string(*occ)
	}
	// The claim's own view: nil exactly when the policy is off, and then the
	// copy is not touched.
	now := uc.Clock.Now()
	c := &claimer{Stations: uc.Stations, Equipment: uc.Equipment, Logger: uc.Logger}
	v := c.equipmentFor(ctx, st, now)
	if v == nil {
		return out, nil
	}
	out.Policy = uc.Equipment.Policy.Mode
	if out.Policy == EquipmentShadow {
		// The claim matches the registered set only in shadow; the read shows
		// what on would use, computed by the very same function.
		v.effective, v.grantsFailed = c.effectiveWithGrants(ctx, v, st.Capabilities())
	}
	if v.grantsFailed {
		return nil, fmt.Errorf("usecases: the equipment grants of station %s could not be read", stationId)
	}
	out.Effective = equipmentCapabilities(v.effective)
	if v.occupant == nil || uc.Sessions == nil {
		return out, nil
	}
	sessions, err := uc.Sessions.ActiveSessionsOf(ctx, stationId, *v.occupant, now)
	if err != nil {
		return nil, fmt.Errorf("usecases: read the equipment sessions at station %s: %w", stationId, err)
	}
	for _, s := range sessions {
		out.Registered = append(out.Registered, StationEquipmentSession{SessionId: s.SessionId, UnitId: s.UnitId, StartedAt: s.StartedAt.UTC()})
		if s.Usable() {
			out.Granted = append(out.Granted, StationEquipmentGrant{SessionId: s.SessionId, UnitId: s.UnitId, Capabilities: sortedCapabilityStrings(s.Capabilities)})
		}
	}
	return out, nil
}

// equipmentCapabilities is the sorted equipment-namespace part of a set.
func equipmentCapabilities(set shared.CapabilitySet) []string {
	out := []string{}
	for c := range set {
		if c.IsEquipmentNeed() {
			out = append(out, string(c))
		}
	}
	slices.Sort(out)
	return out
}

func sortedCapabilityStrings(set shared.CapabilitySet) []string {
	out := make([]string, 0, len(set))
	for c := range set {
		out = append(out, string(c))
	}
	slices.Sort(out)
	return out
}
