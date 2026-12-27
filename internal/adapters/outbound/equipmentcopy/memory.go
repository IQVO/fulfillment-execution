package equipmentcopy

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

// MemoryStore is a thread-safe in-memory equipment copy for unit tests. It
// applies the same version guard and the same session rules as PostgresStore,
// at the same (microsecond) time precision. It has no transactional backing:
// the use case then releases the processed-event claim itself when a write
// fails.
type MemoryStore struct {
	mu       sync.RWMutex
	units    map[string]unitRow
	sessions map[string]sessionRow
}

type unitRow struct {
	site    string
	status  string
	version int64
}

type sessionRow struct {
	unitId    string
	stationId string
	associate string
	caps      []string
	from      time.Time
	until     *time.Time
}

var (
	_ ports.EquipmentCopy           = (*MemoryStore)(nil)
	_ ports.EquipmentGrants         = (*MemoryStore)(nil)
	_ ports.EquipmentUnitLookup     = (*MemoryStore)(nil)
	_ ports.EquipmentSessions       = (*MemoryStore)(nil)
	_ ports.EquipmentActiveSessions = (*MemoryStore)(nil)
)

// NewMemoryStore constructs an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{units: map[string]unitRow{}, sessions: map[string]sessionRow{}}
}

// instant is the precision Postgres keeps (timestamptz, microseconds).
func instant(t time.Time) time.Time { return t.UTC().Truncate(time.Microsecond) }

// RecordUnitStatus implements ports.EquipmentCopy.
func (s *MemoryStore) RecordUnitStatus(_ context.Context, rec ports.EquipmentUnitStatus) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.units[rec.UnitId]; ok && cur.version > rec.Version {
		return false, nil
	}
	s.units[rec.UnitId] = unitRow{site: rec.Site, status: rec.Status, version: rec.Version}
	return true, nil
}

// UnitStatusOf implements ports.EquipmentUnitLookup.
func (s *MemoryStore) UnitStatusOf(_ context.Context, unitId string) (string, int64, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	row, ok := s.units[unitId]
	return row.status, row.version, ok, nil
}

// StartSession implements ports.EquipmentCopy.
func (s *MemoryStore) StartSession(_ context.Context, rec ports.EquipmentSessionStart) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := sessionRow{
		unitId: rec.UnitId, stationId: rec.StationId, associate: rec.AssociateId,
		caps: sortedCapabilities(rec.Capabilities), from: instant(rec.StartedAt),
	}
	if cur, ok := s.sessions[rec.SessionId]; ok {
		row.until = cur.until
	}
	s.sessions[rec.SessionId] = row
	return true, nil
}

// EndSession implements ports.EquipmentCopy.
func (s *MemoryStore) EndSession(_ context.Context, rec ports.EquipmentSessionEnd) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	endedAt := instant(rec.EndedAt)
	cur, ok := s.sessions[rec.SessionId]
	if !ok {
		s.sessions[rec.SessionId] = sessionRow{unitId: rec.UnitId, stationId: rec.StationId, associate: rec.AssociateId, from: endedAt, until: &endedAt}
		return true, nil
	}
	if cur.until != nil {
		return false, nil
	}
	cur.until = &endedAt
	s.sessions[rec.SessionId] = cur
	return true, nil
}

// GrantsFor implements ports.EquipmentGrants.
func (s *MemoryStore) GrantsFor(_ context.Context, stationId shared.StationId, occupant station.OccupantId, when time.Time) (shared.CapabilitySet, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := instant(when)
	out := make(shared.CapabilitySet)
	for _, row := range s.sessions {
		if row.stationId == "" || row.stationId != string(stationId) || row.associate != string(occupant) {
			continue
		}
		if now.Before(row.from) || (row.until != nil && !now.Before(*row.until)) {
			continue
		}
		if !s.usable(row) {
			continue
		}
		for _, c := range row.caps {
			out[shared.Capability(c)] = struct{}{}
		}
	}
	return out, nil
}

// usable reports whether the unit of a session lends its capabilities: it has
// no status row yet, or its status is AVAILABLE or IN_USE.
func (s *MemoryStore) usable(row sessionRow) bool {
	unit, ok := s.units[row.unitId]
	return !ok || usableStatus(unit.status)
}

// StationsWithOpenSessionOn implements ports.EquipmentSessions.
func (s *MemoryStore) StationsWithOpenSessionOn(_ context.Context, unitId string) ([]shared.StationId, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	seen := map[shared.StationId]struct{}{}
	for _, row := range s.sessions {
		if row.unitId == unitId && row.until == nil && row.stationId != "" {
			seen[shared.StationId(row.stationId)] = struct{}{}
		}
	}
	out := make([]shared.StationId, 0, len(seen))
	for st := range seen {
		out = append(out, st)
	}
	slices.Sort(out)
	return out, nil
}

// StationOfSession implements ports.EquipmentSessions.
func (s *MemoryStore) StationOfSession(_ context.Context, sessionId string) (shared.StationId, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	row, ok := s.sessions[sessionId]
	if !ok || row.stationId == "" {
		return "", false, nil
	}
	return shared.StationId(row.stationId), true, nil
}

// ActiveSessionsOf implements ports.EquipmentActiveSessions.
func (s *MemoryStore) ActiveSessionsOf(_ context.Context, stationId shared.StationId, occupant station.OccupantId, when time.Time) ([]ports.EquipmentActiveSession, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := instant(when)
	out := []ports.EquipmentActiveSession{}
	for id, row := range s.sessions {
		if row.stationId == "" || row.stationId != string(stationId) || row.associate != string(occupant) {
			continue
		}
		if now.Before(row.from) || (row.until != nil && !now.Before(*row.until)) {
			continue
		}
		unit, known := s.units[row.unitId]
		caps := make(shared.CapabilitySet, len(row.caps))
		for _, c := range row.caps {
			caps[shared.Capability(c)] = struct{}{}
		}
		out = append(out, ports.EquipmentActiveSession{
			SessionId: id, UnitId: row.unitId, StartedAt: row.from, Capabilities: caps, UnitStatus: unit.status, UnitKnown: known,
		})
	}
	sortActive(out)
	return out, nil
}
