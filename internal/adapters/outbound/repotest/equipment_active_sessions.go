package repotest

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

// The read of the station equipment answer (ADR 0078): the sessions an
// occupant has open at a station at an instant, with the status of the unit
// of each, whether or not that unit still lends its capabilities.

func active(t *testing.T, s EquipmentStore, st shared.StationId, who station.OccupantId, when time.Time) []ports.EquipmentActiveSession {
	t.Helper()
	got, err := s.ActiveSessionsOf(context.Background(), st, who, when)
	must(t, err)
	return got
}

func wantSessionIds(t *testing.T, got []ports.EquipmentActiveSession, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("sessions = %v, want %v", sessionIds(got), want)
	}
	for i := range want {
		if got[i].SessionId != want[i] {
			t.Fatalf("sessions = %v, want %v", sessionIds(got), want)
		}
	}
}

func sessionIds(got []ports.EquipmentActiveSession) []string {
	out := make([]string, len(got))
	for i, g := range got {
		out[i] = g.SessionId
	}
	return out
}

// RunEquipmentActiveSessions runs the active-sessions part of the equipment
// copy contract; RunEquipmentCopy calls it, so both adapters pass it.
func RunEquipmentActiveSessions(t *testing.T, fresh func(t *testing.T) EquipmentStore) {
	cases := []struct {
		name string
		run  func(t *testing.T, s EquipmentStore)
	}{
		{"ActiveSessionsOfAnOccupantWithNoSessionIsEmptyAndNotNil", activeNone},
		{"ASessionIsActiveFromItsStartInclusiveUntilItsEndExclusive", activeWindow},
		{"ASessionOfAnotherOccupantOrStationOrWithoutOneIsNotListed", activeMatchesOccupantAndStation},
		{"SessionsComeOutByStartThenIdWhateverTheOrderTheyWereSaved", activeOrdered},
		{"AUnitThatIsNotUsableIsStillListedWithItsStatus", activeUnusableListed},
		{"AUnitWithNoStatusRowIsListedAsUnknownAndUsable", activeUnknownUnit},
		{"TheCapabilitiesAreTheSignOnSnapshot", activeCapabilities},
		{"TheUsableSessionsCapabilitiesAreExactlyTheGrants", activeAgreeWithGrants},
		{"TheActiveSessionsReadIsACopyTheCallerMayChange", activeCopyOnRead},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.run(t, fresh(t)) })
	}
}

func activeNone(t *testing.T, s EquipmentStore) {
	if got := active(t, s, stationA, assocA, at(0)); got == nil || len(got) != 0 {
		t.Fatalf("an occupant with no session: %v, want a non-nil empty list", got)
	}
}

func activeWindow(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	wantSessionIds(t, active(t, s, stationA, assocA, at(1).Add(-time.Nanosecond)))
	wantSessionIds(t, active(t, s, stationA, assocA, at(1)), sessOne)
	end(t, s, sessOne, at(10))
	wantSessionIds(t, active(t, s, stationA, assocA, at(10).Add(-time.Microsecond)), sessOne)
	wantSessionIds(t, active(t, s, stationA, assocA, at(10)))
}

func activeMatchesOccupantAndStation(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(0))
	start(t, s, sessTwo, unitRT02, stationB, assocA, lift, at(0))
	start(t, s, sessTre, unitRT02, "", assocA, lift, at(0))
	wantSessionIds(t, active(t, s, stationA, assocA, at(5)), sessOne)
	wantSessionIds(t, active(t, s, stationA, assocB, at(5))) // left open by A, nothing for B
	wantSessionIds(t, active(t, s, stationB, assocA, at(5)), sessTwo)
}

func activeOrdered(t *testing.T, s EquipmentStore) {
	start(t, s, sessTre, unitRT01, stationA, assocA, lift, at(3))
	start(t, s, sessTwo, unitRT02, stationA, assocA, scanner, at(1))
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	wantSessionIds(t, active(t, s, stationA, assocA, at(5)), sessOne, sessTwo, sessTre)
}

func activeUnusableListed(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(0))
	status(t, s, unitRT01, statusOutOfSv, 2, at(1))
	got := active(t, s, stationA, assocA, at(5))
	wantSessionIds(t, got, sessOne)
	if got[0].UnitId != unitRT01 || !got[0].UnitKnown || got[0].UnitStatus != statusOutOfSv || got[0].Usable() {
		t.Fatalf("session = %+v, want the unit known, OUT_OF_SERVICE and not usable", got[0])
	}
	status(t, s, unitRT01, statusInUse, 3, at(2))
	if got := active(t, s, stationA, assocA, at(5)); !got[0].Usable() || got[0].UnitStatus != statusInUse {
		t.Fatalf("session = %+v, want usable again at IN_USE", got[0])
	}
}

func activeUnknownUnit(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(0))
	got := active(t, s, stationA, assocA, at(5))
	if got[0].UnitKnown || !got[0].Usable() {
		t.Fatalf("session = %+v, want an unknown unit that is usable", got[0])
	}
}

func activeCapabilities(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(0))
	got := active(t, s, stationA, assocA, at(5))
	wantGrants(t, got[0].Capabilities, lift, "the sign-on snapshot")
	if got[0].StartedAt.UTC() != at(0) {
		t.Fatalf("startedAt = %v, want %v", got[0].StartedAt, at(0))
	}
}

// The read of the session list and the read of the grants are two queries over
// one copy; the usable sessions' capabilities must be exactly the grants.
func activeAgreeWithGrants(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(0))
	start(t, s, sessTwo, unitRT02, stationA, assocA, scanner, at(1))
	start(t, s, sessTre, unitRT02, stationA, assocB, lift, at(1))
	for _, step := range []func(){
		func() {},
		func() { status(t, s, unitRT02, statusOutOfSv, 2, at(2)) },
		func() { end(t, s, sessOne, at(3)) },
		func() { status(t, s, unitRT02, statusInUse, 3, at(4)) },
	} {
		step()
		for _, who := range []station.OccupantId{assocA, assocB} {
			union := shared.CapabilitySet{}
			for _, sess := range active(t, s, stationA, who, at(5)) {
				if sess.Usable() {
					for c := range sess.Capabilities {
						union[c] = struct{}{}
					}
				}
			}
			wantGrants(t, union, grants(t, s, stationA, who, at(5)), "usable sessions vs GrantsFor")
		}
	}
}

func activeCopyOnRead(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(0))
	got := active(t, s, stationA, assocA, at(5))
	got[0].Capabilities["equip:forged"] = struct{}{}
	got[0].SessionId = "changed"
	wantGrants(t, active(t, s, stationA, assocA, at(5))[0].Capabilities, lift, "after the caller changed its copy")
}
