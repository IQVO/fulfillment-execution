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

// EquipmentStore is everything the equipment copy adapters offer: the write
// side the consumer drives, the grants the claim reads and the unit status
// read.
type EquipmentStore interface {
	ports.EquipmentCopy
	ports.EquipmentGrants
	ports.EquipmentUnitLookup
}

var equipBase = time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)

const (
	statusInUse   = "IN_USE"
	statusOutOfSv = "OUT_OF_SERVICE"
	unitRT01      = "0194f3c2-7b1a-7c3e-8a5d-000000000001"
	unitRT02      = "0194f3c2-7b1a-7c3e-8a5d-000000000002"
	stationA      = shared.StationId("S-12")
	stationB      = shared.StationId("S-13")
	assocA        = station.OccupantId("A-100")
	assocB        = station.OccupantId("A-101")
	sessOne       = "0194f3c2-7b1a-7c3e-aa5d-000000000001"
	sessTwo       = "0194f3c2-7b1a-7c3e-aa5d-000000000002"
	sessTre       = "0194f3c2-7b1a-7c3e-aa5d-000000000003"
)

var (
	lift    = shared.NewCapabilitySet("access:LIFT_HIGH", "equip:reach-truck", "hu:pallet")
	scanner = shared.NewCapabilitySet("equip:scanner")
)

func at(minutes int) time.Time { return equipBase.Add(time.Duration(minutes) * time.Minute) }

// RunEquipmentCopy runs the equipment copy contract against any
// EquipmentStore: the in-memory double and the Postgres store must behave
// identically. fresh returns an empty store.
func RunEquipmentCopy(t *testing.T, fresh func(t *testing.T) EquipmentStore) {
	cases := []struct {
		name string
		run  func(t *testing.T, s EquipmentStore)
	}{
		{"AnOccupantWithNoSessionHoldsAnEmptySetAndNoError", noSession},
		{"ASignOnGrantsItsCapabilitiesFromItsStartInclusive", grantsFromStart},
		{"ASignOffEndsTheGrantAtItsInstantExclusive", grantsUntilEnd},
		{"ASessionLeftOpenByOneGrantsNothingToAnotherAtTheSameStation", occupantMatch},
		{"ASessionGrantsNothingAtAnotherStation", stationMatch},
		{"ASessionWithoutAStationGrantsNothingAnywhere", noStation},
		{"TwoSessionsOfOneOccupantGrantTheUnion", unionOfSessions},
		{"AUnitWithNoStatusRowIsUsable", unitWithoutStatus},
		{"OnlyAvailableAndInUseGrant", usableStatuses},
		{"AStatusThatIsNotUsableHidesTheGrantAndALaterUsableOneRestoresIt", statusToggles},
		{"ALowerVersionIsIgnored", lowerVersion},
		{"AnEqualVersionIsADuplicateSafeFactAndApplies", equalVersion},
		{"AHigherVersionReplacesTheStatus", higherVersion},
		{"UnitVersionsDoNotInterfere", unitsIsolated},
		{"TheSamePersonOnTheSameUnitTomorrowIsANewSession", newSessionSameUnit},
		{"ReplayingASignOnChangesNothing", replaySignOn},
		{"ASignOffBeforeItsSignOnLeavesTheSessionEnded", signOffFirst},
		{"ASecondSignOffKeepsTheFirstEnd", firstEndWins},
		{"ASignOffOfAnUnknownSessionGrantsNothing", signOffUnknown},
		{"TheGrantsReadAreACopyTheCallerMayChange", grantsCopyOnRead},
		{"TimesCompareAtMicrosecondPrecision", microseconds},
		{"AUnitStatusRoundTrips", statusRoundTrip},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.run(t, fresh(t)) })
	}
}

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

func noSession(t *testing.T, s EquipmentStore) {
	got, err := s.GrantsFor(context.Background(), stationA, assocA, at(0))
	must(t, err)
	if got == nil || len(got) != 0 {
		t.Fatalf("an occupant with no session: grants = %v, want a non-nil empty set", got)
	}
}

func grantsFromStart(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	wantGrants(t, grants(t, s, stationA, assocA, at(1).Add(-time.Nanosecond)), nil, "just before the start")
	wantGrants(t, grants(t, s, stationA, assocA, at(1)), lift, "at the start (inclusive)")
	wantGrants(t, grants(t, s, stationA, assocA, at(500)), lift, "long after, still open")
}

func grantsUntilEnd(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	if !end(t, s, sessOne, at(10)) {
		t.Fatal("ending an open session must report a change")
	}
	wantGrants(t, grants(t, s, stationA, assocA, at(10).Add(-time.Microsecond)), lift, "just before the end")
	wantGrants(t, grants(t, s, stationA, assocA, at(10)), nil, "at the end (exclusive)")
	wantGrants(t, grants(t, s, stationA, assocA, at(11)), nil, "after the end")
}

func occupantMatch(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	wantGrants(t, grants(t, s, stationA, assocB, at(5)), nil, "B checks in at A's station")
	wantGrants(t, grants(t, s, stationA, assocA, at(5)), lift, "A still holds it")
	if got := grants(t, s, stationA, "", at(5)); len(got) != 0 {
		t.Fatalf("an empty occupant holds %v, want nothing", sortedCaps(got))
	}
}

func stationMatch(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	wantGrants(t, grants(t, s, stationB, assocA, at(5)), nil, "the same person at another station")
}

func noStation(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, "", assocA, lift, at(1))
	for _, st := range []shared.StationId{stationA, stationB, ""} {
		if got := grants(t, s, st, assocA, at(5)); len(got) != 0 {
			t.Fatalf("a session with no station grants %v at %q, want nothing", sortedCaps(got), st)
		}
	}
}

func unionOfSessions(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	start(t, s, sessTwo, unitRT02, stationA, assocA, scanner, at(2))
	wantGrants(t, grants(t, s, stationA, assocA, at(5)), shared.NewCapabilitySet("access:LIFT_HIGH", "equip:reach-truck", "hu:pallet", "equip:scanner"), "union")
	end(t, s, sessOne, at(6))
	wantGrants(t, grants(t, s, stationA, assocA, at(7)), scanner, "one ended")
}

func unitWithoutStatus(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	if _, _, ok, err := s.UnitStatusOf(context.Background(), unitRT01); err != nil || ok {
		t.Fatalf("a unit never heard of: ok = %v, err = %v; want a miss", ok, err)
	}
	wantGrants(t, grants(t, s, stationA, assocA, at(5)), lift, "no status row")
}

func usableStatuses(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	version := int64(1)
	for _, c := range []struct {
		status string
		grants bool
	}{
		{"AVAILABLE", true}, {statusInUse, true},
		{"AWAITING_INSPECTION", false}, {statusOutOfSv, false}, {"CHARGING", false}, {"SOMETHING_ELSE", false},
	} {
		status(t, s, unitRT01, c.status, version, at(2))
		version++
		want := lift
		if !c.grants {
			want = nil
		}
		wantGrants(t, grants(t, s, stationA, assocA, at(5)), want, "status "+c.status)
	}
}

func statusToggles(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	status(t, s, unitRT01, statusInUse, 3, at(1))
	status(t, s, unitRT01, statusOutOfSv, 4, at(2))
	wantGrants(t, grants(t, s, stationA, assocA, at(5)), nil, "out of service")
	status(t, s, unitRT01, "AVAILABLE", 5, at(3))
	wantGrants(t, grants(t, s, stationA, assocA, at(5)), lift, "back in service")
}

func lowerVersion(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	status(t, s, unitRT01, statusOutOfSv, 6, at(5))
	if status(t, s, unitRT01, statusInUse, 3, at(1)) {
		t.Fatal("a lower version must report no change")
	}
	st, v, ok, err := s.UnitStatusOf(context.Background(), unitRT01)
	if err != nil || !ok || st != statusOutOfSv || v != 6 {
		t.Fatalf("unit = %q v%d ok=%v err=%v; the lower version must not replace it", st, v, ok, err)
	}
	wantGrants(t, grants(t, s, stationA, assocA, at(6)), nil, "a stale IN_USE must not restore the grant")
}

func equalVersion(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	status(t, s, unitRT01, statusInUse, 3, at(1))
	if !status(t, s, unitRT01, statusInUse, 3, at(1)) {
		t.Fatal("an equal version applies (the events of one command share it)")
	}
	status(t, s, unitRT01, statusOutOfSv, 3, at(2))
	st, _, _, _ := s.UnitStatusOf(context.Background(), unitRT01)
	if st != statusOutOfSv {
		t.Fatalf("status = %q; the later fact of an equal version wins", st)
	}
}

func higherVersion(t *testing.T, s EquipmentStore) {
	status(t, s, unitRT01, "AVAILABLE", 1, at(0))
	if !status(t, s, unitRT01, statusInUse, 2, at(1)) {
		t.Fatal("a higher version must report a change")
	}
	st, v, ok, err := s.UnitStatusOf(context.Background(), unitRT01)
	if err != nil || !ok || st != statusInUse || v != 2 {
		t.Fatalf("unit = %q v%d ok=%v err=%v", st, v, ok, err)
	}
}

func unitsIsolated(t *testing.T, s EquipmentStore) {
	status(t, s, unitRT01, statusInUse, 9, at(0))
	if !status(t, s, unitRT02, "AVAILABLE", 1, at(0)) {
		t.Fatal("another unit's version must not guard this one")
	}
	if st, v, ok, _ := s.UnitStatusOf(context.Background(), unitRT01); !ok || st != statusInUse || v != 9 {
		t.Fatalf("unit 1 = %q v%d ok=%v", st, v, ok)
	}
}

func newSessionSameUnit(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	end(t, s, sessOne, at(10))
	start(t, s, sessTwo, unitRT01, stationA, assocA, lift, at(20))
	wantGrants(t, grants(t, s, stationA, assocA, at(15)), nil, "between the two sessions")
	wantGrants(t, grants(t, s, stationA, assocA, at(25)), lift, "the new session is not absorbed as a replay of the ended one")
	wantGrants(t, grants(t, s, stationA, assocA, at(5)), lift, "the first session still answers for its own window")
}

func replaySignOn(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	wantGrants(t, grants(t, s, stationA, assocA, at(5)), lift, "twice")
	end(t, s, sessOne, at(10))
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	wantGrants(t, grants(t, s, stationA, assocA, at(11)), nil, "a replayed sign-on never reopens an ended session")
}

func signOffFirst(t *testing.T, s EquipmentStore) {
	end(t, s, sessOne, at(10))
	wantGrants(t, grants(t, s, stationA, assocA, at(5)), nil, "the placeholder grants nothing")
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	wantGrants(t, grants(t, s, stationA, assocA, at(5)), lift, "the late sign-on fills in the window")
	wantGrants(t, grants(t, s, stationA, assocA, at(10)), nil, "and the session stays ended")
	wantGrants(t, grants(t, s, stationA, assocA, at(30)), nil, "for good")
}

func firstEndWins(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	end(t, s, sessOne, at(10))
	if end(t, s, sessOne, at(20)) {
		t.Fatal("a second end must report no change")
	}
	wantGrants(t, grants(t, s, stationA, assocA, at(15)), nil, "the later end must not reopen the window")
}

func signOffUnknown(t *testing.T, s EquipmentStore) {
	end(t, s, sessTre, at(10))
	for _, m := range []int{0, 5, 10, 15} {
		if got := grants(t, s, stationA, assocA, at(m)); len(got) != 0 {
			t.Fatalf("an unknown session granted %v at +%dm", sortedCaps(got), m)
		}
	}
}

func grantsCopyOnRead(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	got := grants(t, s, stationA, assocA, at(5))
	got["equip:injected"] = struct{}{}
	wantGrants(t, grants(t, s, stationA, assocA, at(5)), lift, "after the caller changed its copy")
	lift2 := shared.NewCapabilitySet("access:STEP")
	start(t, s, sessTwo, unitRT02, stationB, assocB, lift2, at(1))
	lift2["access:VNA"] = struct{}{}
	wantGrants(t, grants(t, s, stationB, assocB, at(5)), shared.NewCapabilitySet("access:STEP"), "after the caller changed the set it stored")
}

func microseconds(t *testing.T, s EquipmentStore) {
	from := equipBase.Add(1500 * time.Nanosecond)
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, from)
	wantGrants(t, grants(t, s, stationA, assocA, equipBase.Add(time.Microsecond)), lift, "the start is truncated to microseconds, like timestamptz")
}

func statusRoundTrip(t *testing.T, s EquipmentStore) {
	if _, _, ok, err := s.UnitStatusOf(context.Background(), unitRT02); err != nil || ok {
		t.Fatalf("an unknown unit: ok = %v err = %v", ok, err)
	}
	status(t, s, unitRT02, "CHARGING", 4, at(0))
	st, v, ok, err := s.UnitStatusOf(context.Background(), unitRT02)
	if err != nil || !ok || st != "CHARGING" || v != 4 {
		t.Fatalf("unit = %q v%d ok=%v err=%v", st, v, ok, err)
	}
}
