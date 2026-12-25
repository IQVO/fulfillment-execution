package repotest

import (
	"context"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

// The small verbs of the equipment copy contract: each fails the test on a
// storage error.

func start(t *testing.T, s EquipmentStore, sess, unit string, st shared.StationId, who station.OccupantId, caps shared.CapabilitySet, from time.Time) {
	t.Helper()
	_, err := s.StartSession(context.Background(), ports.EquipmentSessionStart{
		SessionId: sess, UnitId: unit, StationId: string(st), AssociateId: string(who), Capabilities: caps, StartedAt: from,
	})
	must(t, err)
}

func end(t *testing.T, s EquipmentStore, sess string, when time.Time) bool {
	t.Helper()
	changed, err := s.EndSession(context.Background(), ports.EquipmentSessionEnd{
		SessionId: sess, UnitId: unitRT01, StationId: string(stationA), AssociateId: string(assocA), EndedAt: when,
	})
	must(t, err)
	return changed
}

func status(t *testing.T, s EquipmentStore, unit, st string, version int64, when time.Time) bool {
	t.Helper()
	changed, err := s.RecordUnitStatus(context.Background(), ports.EquipmentUnitStatus{UnitId: unit, Site: "WH1", Status: st, Version: version, At: when})
	must(t, err)
	return changed
}

func grants(t *testing.T, s EquipmentStore, st shared.StationId, who station.OccupantId, when time.Time) shared.CapabilitySet {
	t.Helper()
	got, err := s.GrantsFor(context.Background(), st, who, when)
	must(t, err)
	return got
}

func wantGrants(t *testing.T, got, want shared.CapabilitySet, what string) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: grants = %v, want %v", what, sortedCaps(got), sortedCaps(want))
	}
}

func sortedCaps(set shared.CapabilitySet) []string {
	out := make([]string, 0, len(set))
	for c := range set {
		out = append(out, string(c))
	}
	sort.Strings(out)
	return out
}
