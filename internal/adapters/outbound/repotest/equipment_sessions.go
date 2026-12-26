package repotest

import (
	"context"
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// The session reads the lease release needs (ADR 0075): which stations hold an
// OPEN session on a unit, and which station a session belongs to.

func openStations(t *testing.T, s EquipmentStore, unit string) []shared.StationId {
	t.Helper()
	got, err := s.StationsWithOpenSessionOn(context.Background(), unit)
	must(t, err)
	return got
}

func wantStations(t *testing.T, got []shared.StationId, want ...shared.StationId) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("stations = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("stations = %v, want %v", got, want)
		}
	}
}

func openStationsOfAUnit(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationB, assocB, lift, at(0)) // saved first, sorts last
	start(t, s, sessTwo, unitRT01, stationA, assocA, lift, at(1))
	start(t, s, sessTre, unitRT02, "S-99", assocA, scanner, at(2))
	wantStations(t, openStations(t, s, unitRT01), stationA, stationB)
	wantStations(t, openStations(t, s, unitRT02), "S-99")
}

func openStationsSkipEndedAndStationless(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(0))
	start(t, s, sessTwo, unitRT01, "", assocB, lift, at(0)) // no station: grants nothing anywhere
	start(t, s, sessTre, unitRT01, stationB, assocB, lift, at(0))
	end(t, s, sessTre, at(5))
	wantStations(t, openStations(t, s, unitRT01), stationA)
}

func openStationsDistinct(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(0))
	start(t, s, sessTwo, unitRT01, stationA, assocB, lift, at(1))
	wantStations(t, openStations(t, s, unitRT01), stationA)
}

func openStationsOfAnUnknownUnit(t *testing.T, s EquipmentStore) {
	wantStations(t, openStations(t, s, "no-such-unit"))
}

func stationOfSession(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(0))
	st, ok, err := s.StationOfSession(context.Background(), sessOne)
	must(t, err)
	if !ok || st != stationA {
		t.Fatalf("station = %q ok=%v, want %q", st, ok, stationA)
	}
	end(t, s, sessOne, at(5)) // an ended session still names where it was held
	if st, ok, _ = s.StationOfSession(context.Background(), sessOne); !ok || st != stationA {
		t.Fatalf("after the end: station = %q ok=%v, want %q", st, ok, stationA)
	}
}

func stationOfSessionUnknownOrStationless(t *testing.T, s EquipmentStore) {
	if st, ok, err := s.StationOfSession(context.Background(), "no-such-session"); err != nil || ok || st != "" {
		t.Fatalf("unknown session: %q %v %v", st, ok, err)
	}
	start(t, s, sessOne, unitRT01, "", assocA, lift, at(0))
	if st, ok, err := s.StationOfSession(context.Background(), sessOne); err != nil || ok || st != "" {
		t.Fatalf("stationless session: %q %v %v", st, ok, err)
	}
}

func stationOfAPlaceholderIsTheSignOffsStation(t *testing.T, s EquipmentStore) {
	end(t, s, sessOne, at(5)) // a sign-off for a session this copy never saw
	st, ok, err := s.StationOfSession(context.Background(), sessOne)
	must(t, err)
	if !ok || st != stationA {
		t.Fatalf("placeholder station = %q ok=%v, want the sign-off's %q", st, ok, stationA)
	}
}
