package station_test

import (
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

var stationModelCaps = []shared.Capability{"pick", "pack", "hazmat", "slam"}

// stationModel is the oracle of one Station: who (if anyone) occupies it, where it sits,
// and which capabilities it holds, kept as plain values (a slice, a string, a flag), never
// through the aggregate's own CapabilitySet logic.
type stationModel struct {
	s        *station.Station
	caps     []shared.Capability
	occupant string
	occupied bool
	location string
}

func (m *stationModel) state() string {
	if m.occupied {
		return "OCCUPIED"
	}
	return "EMPTY"
}

func (m *stationModel) expect(t *rapid.T, op string, got, want error) {
	if want != nil && !errors.Is(got, want) {
		t.Fatalf("%s on %s station: got %v, want %v", op, m.state(), got, want)
	}
	if want == nil && got != nil {
		t.Fatalf("%s on %s station: unexpected %v", op, m.state(), got)
	}
}

// checkIn draws the occupant from a tiny pool (duplicates and the empty id included).
func (m *stationModel) checkIn(t *rapid.T) {
	who := rapid.SampledFrom([]string{"w-1", "w-2", "robot-7", ""}).Draw(t, "occupant")
	err := m.s.CheckIn(station.OccupantId(who))
	if m.occupied {
		m.expect(t, "check-in", err, station.ErrOccupied)
		return
	}
	m.expect(t, "check-in", err, nil)
	m.occupied, m.occupant = true, who
}

func (m *stationModel) checkOut(t *rapid.T) {
	err := m.s.CheckOut()
	if !m.occupied {
		m.expect(t, "check-out", err, station.ErrNotOccupied)
		return
	}
	m.expect(t, "check-out", err, nil)
	m.occupied, m.occupant = false, ""
}

func (m *stationModel) relocate(t *rapid.T) {
	m.location = rapid.SampledFrom([]string{"", "WH1-FWD-AMB-A01-01-01-A", "WH2-RES-AMB-B02-03-04-C"}).Draw(t, "location")
	m.s.SetLocationCode(m.location)
}

// accept observes CanAccept / ValidateAccept: a task is acceptable exactly when every one
// of its capabilities is one the station holds (a linear scan of the model's slice).
func (m *stationModel) accept(t *rapid.T) {
	required := rapid.SliceOfNDistinct(rapid.SampledFrom(stationModelCaps), 0, 4, func(c shared.Capability) string { return string(c) }).Draw(t, "required")
	want := true
	for _, r := range required {
		held := false
		for _, c := range m.caps {
			held = held || c == r
		}
		want = want && held
	}
	set := shared.NewCapabilitySet(required...)
	if got := m.s.CanAccept(set); got != want {
		t.Fatalf("CanAccept(%v) with %v = %v, want %v", required, m.caps, got, want)
	}
	err := m.s.ValidateAccept(set)
	if want {
		m.expect(t, "validate-accept", err, nil)
		return
	}
	m.expect(t, "validate-accept", err, station.ErrCapabilityMismatch)
}

// check compares every getter with the model and proves the persisted shape round-trips:
// RehydrateWithLocation of what the getters expose is the same station.
func (m *stationModel) check(t *rapid.T) {
	if m.s.IsOccupied() != m.occupied {
		t.Fatalf("IsOccupied = %v, model %v", m.s.IsOccupied(), m.occupied)
	}
	occ := m.s.Occupant()
	if (occ != nil) != m.occupied || (occ != nil && string(*occ) != m.occupant) {
		t.Fatalf("occupant %v, model %q (occupied %v)", occ, m.occupant, m.occupied)
	}
	if m.s.LocationCode() != m.location || m.s.Id() != "st-1" || len(m.s.Capabilities()) != len(m.caps) {
		t.Fatalf("location %q id %q caps %v, model %q st-1 %v", m.s.LocationCode(), m.s.Id(), m.s.Capabilities(), m.location, m.caps)
	}
	back := station.RehydrateWithLocation(m.s.Id(), m.s.Capabilities(), m.s.Occupant(), m.s.LocationCode())
	if back.IsOccupied() != m.s.IsOccupied() || back.LocationCode() != m.s.LocationCode() || (occ != nil && *back.Occupant() != *occ) {
		t.Fatal("RehydrateWithLocation(getters) is not the same station")
	}
}

func runStationModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		caps := rapid.SliceOfNDistinct(rapid.SampledFrom(stationModelCaps), 0, 4, func(c shared.Capability) string { return string(c) }).Draw(t, "caps")
		m := &stationModel{s: station.New("st-1", shared.NewCapabilitySet(caps...)), caps: caps}
		cov.repeat(t, map[string]func(*rapid.T){
			"checkIn": m.checkIn, "checkOut": m.checkOut, "relocate": m.relocate, "accept": m.accept,
		}, m.check, m.state)
	})
}

// TestStationModelProp drives one Station through random CheckIn / CheckOut / SetLocationCode /
// CanAccept calls: one occupant at a time, a second check-in or a check-out of an empty station
// is refused with its error and changes nothing, and acceptance is exactly capability subset.
func TestStationModelProp(t *testing.T) { runStationModel(t, nil) }

// TestStationModelPropCoverage: the generator runs every action and reaches both states.
func TestStationModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runStationModel(t, cov)
	cov.require(t, "EMPTY", "OCCUPIED")
}
