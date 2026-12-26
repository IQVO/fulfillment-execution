package repotest

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// RunEquipmentSiteGrants runs the GrantsAtSite contract (ADR 0077): the read
// behind the equipment wait sweep. It returns the union of the capabilities of
// every session open at the instant, on a usable unit of the site. The site is
// the unit's: a session records no site of its own.
func RunEquipmentSiteGrants(t *testing.T, fresh func(t *testing.T) EquipmentStore) {
	cases := []struct {
		name string
		run  func(t *testing.T, s EquipmentStore)
	}{
		{"ASiteWithNoSessionHoldsAnEmptySetAndNoError", siteEmpty},
		{"TheUnionOfEverySessionOfTheSiteAcrossStationsAndOccupants", siteUnion},
		{"ASessionOfAnotherSitesUnitIsNotCounted", siteOther},
		{"ASessionCountsFromItsStartInclusiveUntilItsEndExclusive", siteInstants},
		{"AnUnusableUnitCountsForNothingAndALaterUsableStatusRestoresIt", siteStatus},
		{"ASessionWithoutAStationStillCounts", siteStationless},
		{"ASessionWhoseUnitHasNoRowCannotBePlacedAndIsNotCounted", siteNoUnitRow},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.run(t, fresh(t)) })
	}
}

// unitAt records a unit's status at a named site (status() always uses WH1).
func unitAt(t *testing.T, s EquipmentStore, unit, site, st string, version int64) {
	t.Helper()
	_, err := s.RecordUnitStatus(context.Background(), ports.EquipmentUnitStatus{UnitId: unit, Site: site, Status: st, Version: version, At: at(0)})
	must(t, err)
}

func atSite(t *testing.T, s EquipmentStore, site string, when time.Time) shared.CapabilitySet {
	t.Helper()
	got, err := s.GrantsAtSite(context.Background(), site, when)
	must(t, err)
	return got
}

func siteEmpty(t *testing.T, s EquipmentStore) {
	got := atSite(t, s, "WH1", at(0))
	if got == nil || len(got) != 0 {
		t.Fatalf("a site with no session: grants = %v, want a non-nil empty set", got)
	}
}

func siteUnion(t *testing.T, s EquipmentStore) {
	unitAt(t, s, unitRT01, "WH1", statusInUse, 1)
	unitAt(t, s, unitRT02, "WH1", "AVAILABLE", 1)
	start(t, s, sessOne, unitRT01, stationA, assocA, shared.NewCapabilitySet("access:LIFT_HIGH"), at(0))
	start(t, s, sessTwo, unitRT01, stationB, assocB, shared.NewCapabilitySet("hu:pallet"), at(1))
	start(t, s, sessTre, unitRT02, "S-99", assocA, scanner, at(2))
	wantGrants(t, atSite(t, s, "WH1", at(5)), shared.NewCapabilitySet("access:LIFT_HIGH", "hu:pallet", "equip:scanner"), "the union")
}

func siteOther(t *testing.T, s EquipmentStore) {
	unitAt(t, s, unitRT01, "WH1", statusInUse, 1)
	unitAt(t, s, unitRT02, "WH2", statusInUse, 1)
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(0))
	start(t, s, sessTwo, unitRT02, stationB, assocB, scanner, at(0))
	wantGrants(t, atSite(t, s, "WH1", at(5)), lift, "WH1")
	wantGrants(t, atSite(t, s, "WH2", at(5)), scanner, "WH2")
	wantGrants(t, atSite(t, s, "wh1", at(5)), nil, "the site is case-sensitive")
}

func siteInstants(t *testing.T, s EquipmentStore) {
	unitAt(t, s, unitRT01, "WH1", statusInUse, 1)
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(1))
	wantGrants(t, atSite(t, s, "WH1", at(1).Add(-time.Nanosecond)), nil, "just before the start")
	wantGrants(t, atSite(t, s, "WH1", at(1)), lift, "at the start (inclusive)")
	if !end(t, s, sessOne, at(10)) {
		t.Fatal("the sign-off must change the copy")
	}
	wantGrants(t, atSite(t, s, "WH1", at(10).Add(-time.Nanosecond)), lift, "just before the end")
	wantGrants(t, atSite(t, s, "WH1", at(10)), nil, "at the end (exclusive)")
}

func siteStatus(t *testing.T, s EquipmentStore) {
	unitAt(t, s, unitRT01, "WH1", statusInUse, 1)
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(0))
	version := int64(1)
	next := func(site, st string) {
		version++
		unitAt(t, s, unitRT01, site, st, version)
	}
	for _, bad := range []string{"AWAITING_INSPECTION", statusOutOfSv, statusCharging, "SOMETHING_NEW"} {
		next("WH1", bad)
		wantGrants(t, atSite(t, s, "WH1", at(5)), nil, bad)
		next("WH1", "AVAILABLE")
		wantGrants(t, atSite(t, s, "WH1", at(5)), lift, "a later usable status restores it ("+bad+")")
	}
	unitAt(t, s, unitRT01, "WH1", statusOutOfSv, 1) // a lower version is ignored
	wantGrants(t, atSite(t, s, "WH1", at(5)), lift, "a lower version changes nothing")
}

func siteStationless(t *testing.T, s EquipmentStore) {
	unitAt(t, s, unitRT01, "WH1", statusInUse, 1)
	start(t, s, sessOne, unitRT01, "", assocA, lift, at(0))
	wantGrants(t, atSite(t, s, "WH1", at(5)), lift, "a session with no station")
}

func siteNoUnitRow(t *testing.T, s EquipmentStore) {
	start(t, s, sessOne, unitRT01, stationA, assocA, lift, at(0))
	wantGrants(t, atSite(t, s, "WH1", at(5)), nil, "no unit row: no site")
}
