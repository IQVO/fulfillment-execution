package memory

import (
	"context"
	"sync"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

// EquipmentGrants is an in-memory ports.EquipmentGrants for tests and local
// runs: sessions are added by the caller, there is no consumer behind it
// (the event-fed copy is a separate adapter). Safe for concurrent use.
type EquipmentGrants struct {
	mu       sync.Mutex
	sessions []grantSession
	err      error
	calls    int
}

type grantSession struct {
	stationId shared.StationId
	occupant  station.OccupantId
	grants    shared.CapabilitySet
	from      time.Time
	until     *time.Time
}

var _ ports.EquipmentGrants = (*EquipmentGrants)(nil)

// NewEquipmentGrants returns an empty fake: nobody holds anything.
func NewEquipmentGrants() *EquipmentGrants { return &EquipmentGrants{} }

// SignOn records an open session of occupant at stationId granting grants
// from the instant from.
func (g *EquipmentGrants) SignOn(stationId shared.StationId, occupant station.OccupantId, from time.Time, grants ...shared.Capability) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.sessions = append(g.sessions, grantSession{stationId: stationId, occupant: occupant, grants: shared.NewCapabilitySet(grants...), from: from})
}

// SignOff ends every open session of occupant at stationId at the instant at.
func (g *EquipmentGrants) SignOff(stationId shared.StationId, occupant station.OccupantId, at time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for i := range g.sessions {
		s := &g.sessions[i]
		if s.stationId == stationId && s.occupant == occupant && s.until == nil {
			end := at
			s.until = &end
		}
	}
}

// FailWith makes every following read fail with err (nil restores reads).
func (g *EquipmentGrants) FailWith(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.err = err
}

// Calls is how many reads were attempted, failed or not.
func (g *EquipmentGrants) Calls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls
}

// GrantsFor implements ports.EquipmentGrants: the union of the sessions of
// that occupant at that station that are active at the instant at (from
// inclusive, until exclusive).
func (g *EquipmentGrants) GrantsFor(_ context.Context, stationId shared.StationId, occupant station.OccupantId, at time.Time) (shared.CapabilitySet, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls++
	if g.err != nil {
		return nil, g.err
	}
	out := make(shared.CapabilitySet)
	for _, s := range g.sessions {
		if s.stationId != stationId || s.occupant != occupant || at.Before(s.from) || (s.until != nil && !at.Before(*s.until)) {
			continue
		}
		for c := range s.grants {
			out[c] = struct{}{}
		}
	}
	return out, nil
}
