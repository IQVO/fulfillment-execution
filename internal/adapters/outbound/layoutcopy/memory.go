package layoutcopy

import (
	"context"
	"maps"
	"sync"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/equipmentneed"
)

// MemoryStore is a thread-safe in-memory layout copy for unit tests. It
// applies the same stale-occurrence guard as PostgresStore, at the same
// (microsecond) precision. It has no transactional backing: the use case
// then releases the processed-event claim itself when a write fails.
type MemoryStore struct {
	mu     sync.RWMutex
	aisles map[string]aisleRow
	slots  map[string]slotRow
}

type aisleRow struct {
	profile equipmentneed.AisleProfile
	at      time.Time
}

type slotRow struct {
	unit string
	at   time.Time
}

var (
	_ ports.LayoutCopy             = (*MemoryStore)(nil)
	_ ports.AisleAccessLookup      = (*MemoryStore)(nil)
	_ ports.SlotHandlingUnitLookup = (*MemoryStore)(nil)
)

// NewMemoryStore constructs an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{aisles: map[string]aisleRow{}, slots: map[string]slotRow{}}
}

// instant is the precision Postgres keeps (timestamptz, microseconds).
func instant(t time.Time) time.Time { return t.UTC().Truncate(time.Microsecond) }

// ReplaceAisleAccess implements ports.LayoutCopy.
func (s *MemoryStore) ReplaceAisleAccess(_ context.Context, rec ports.AisleAccessRecord) (bool, error) {
	at := instant(rec.DeclaredAt)
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, exists := s.aisles[rec.AisleId]
	if exists && cur.at.After(at) {
		return false, nil
	}
	if rec.Cleared() {
		delete(s.aisles, rec.AisleId)
		return exists, nil
	}
	s.aisles[rec.AisleId] = aisleRow{
		profile: equipmentneed.AisleProfile{AccessClass: rec.AccessClass, LevelAccess: maps.Clone(rec.LevelAccess)},
		at:      at,
	}
	return true, nil
}

// AccessProfileOf implements ports.AisleAccessLookup. The returned profile
// owns its map.
func (s *MemoryStore) AccessProfileOf(_ context.Context, aisleId string) (equipmentneed.AisleProfile, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	row, ok := s.aisles[aisleId]
	if !ok {
		return equipmentneed.AisleProfile{}, false, nil
	}
	return equipmentneed.AisleProfile{AccessClass: row.profile.AccessClass, LevelAccess: maps.Clone(row.profile.LevelAccess)}, true, nil
}

// SetSlotHandlingUnit implements ports.LayoutCopy.
func (s *MemoryStore) SetSlotHandlingUnit(_ context.Context, rec ports.SlotHandlingUnitRecord) (bool, error) {
	at := instant(rec.At)
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.slots[rec.LocationCode]; ok && cur.at.After(at) {
		return false, nil
	}
	s.slots[rec.LocationCode] = slotRow{unit: rec.HandlingUnit, at: at}
	return true, nil
}

// RemoveSlot implements ports.LayoutCopy.
func (s *MemoryStore) RemoveSlot(_ context.Context, locationCode string, at time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.slots[locationCode]
	if !ok || cur.at.After(instant(at)) {
		return false, nil
	}
	delete(s.slots, locationCode)
	return true, nil
}

// HandlingUnitOf implements ports.SlotHandlingUnitLookup.
func (s *MemoryStore) HandlingUnitOf(_ context.Context, locationCode string) (string, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	row, ok := s.slots[locationCode]
	return row.unit, ok, nil
}
