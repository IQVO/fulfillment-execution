package repotest

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/equipmentneed"
)

// LayoutStore is everything the layout copy adapters offer: the write side
// the consumer drives and the two read sides the creation-time derivation
// uses.
type LayoutStore interface {
	ports.LayoutCopy
	ports.AisleAccessLookup
	ports.SlotHandlingUnitLookup
}

var layoutBase = time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)

// The class and unit values of facility-layout's vocabulary the suite uses.
const (
	classFloor    = "FLOOR"
	classStep     = "STEP"
	classLiftLow  = "LIFT_LOW"
	classLiftHigh = "LIFT_HIGH"
	unitPallet    = "PALLET"
	unitCase      = "CASE"
)

const (
	aisleA07 = "WH1-STOR-AMB-A07"
	aisleA08 = "WH1-STOR-AMB-A08"
	slotL06  = "WH1-STOR-AMB-A07-03-06-B"
	slotL01  = "WH1-STOR-AMB-A07-03-01-A"
)

func aisleRec(id, class string, levels map[string]string, at time.Time) ports.AisleAccessRecord {
	return ports.AisleAccessRecord{AisleId: id, SiteCode: "WH1", AccessClass: class, LevelAccess: levels, DeclaredAt: at}
}

// RunLayoutCopy runs the layout copy contract against any LayoutStore: the
// in-memory double and the Postgres store must behave identically. fresh
// returns an empty store.
func RunLayoutCopy(t *testing.T, fresh func(t *testing.T) LayoutStore) {
	cases := []struct {
		name string
		run  func(t *testing.T, s LayoutStore)
	}{
		{"AnUnknownAisleIsAMissNotAnError", unknownAisle},
		{"AProfileRoundTripsWithItsLevelKeysVerbatim", aisleRoundTrip},
		{"AProfileWithLevelsOnlyHasNoDefaultClass", aisleLevelsOnly},
		{"AProfileWithAClassOnlyHasNoLevels", aisleClassOnly},
		{"DeclaringAgainReplacesTheWholeState", aisleReplaces},
		{"ClearingDeletesTheRow", aisleCleared},
		{"ClearingAnUnknownAisleChangesNothing", aisleClearUnknown},
		{"AnOlderDeclarationNeverReplacesANewerOne", aisleStale},
		{"AnOlderClearNeverDeletesANewerProfile", aisleStaleClear},
		{"TheSameInstantAppliesAgain", aisleSameInstant},
		{"AisleRowsDoNotInterfere", aisleIsolated},
		{"TheProfileReadIsACopyTheCallerMayChange", aisleCopyOnRead},
		{"TheProfileResolvesLevelsLikeTheDomainDoes", aisleResolves},
		{"AnUnknownSlotIsAMissNotAnError", unknownSlot},
		{"ASlotUnitRoundTripsAndIsReplaced", slotReplaces},
		{"AnOlderSlotUnitNeverReplacesANewerOne", slotStale},
		{"RemovingASlotDeletesItsRow", slotRemoved},
		{"RemovingAnUnknownSlotChangesNothing", slotRemoveUnknown},
		{"AnOlderRemovalNeverDeletesANewerUnit", slotStaleRemoval},
		{"SlotRowsDoNotInterfere", slotIsolated},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.run(t, fresh(t)) })
	}
}

func profileOf(t *testing.T, s LayoutStore, aisle string) (equipmentneed.AisleProfile, bool) {
	t.Helper()
	p, ok, err := s.AccessProfileOf(context.Background(), aisle)
	must(t, err)
	return p, ok
}

func replace(t *testing.T, s LayoutStore, rec ports.AisleAccessRecord, wantChanged bool) {
	t.Helper()
	changed, err := s.ReplaceAisleAccess(context.Background(), rec)
	must(t, err)
	if changed != wantChanged {
		t.Fatalf("ReplaceAisleAccess(%s at %s) changed = %v, want %v", rec.AisleId, rec.DeclaredAt.Format(time.RFC3339), changed, wantChanged)
	}
}

func unknownAisle(t *testing.T, s LayoutStore) {
	if p, ok := profileOf(t, s, aisleA07); ok || p.AccessClass != "" || p.LevelAccess != nil {
		t.Fatalf("empty copy answered %+v, %v; want a miss", p, ok)
	}
}

func aisleRoundTrip(t *testing.T, s LayoutStore) {
	levels := map[string]string{"01": classFloor, "02": classStep, "06": classLiftHigh}
	replace(t, s, aisleRec(aisleA07, classLiftLow, levels, layoutBase), true)
	got, ok := profileOf(t, s, aisleA07)
	want := equipmentneed.AisleProfile{AccessClass: classLiftLow, LevelAccess: levels}
	if !ok || !reflect.DeepEqual(got, want) {
		t.Fatalf("read %+v, %v; want %+v", got, ok, want)
	}
}

func aisleLevelsOnly(t *testing.T, s LayoutStore) {
	replace(t, s, aisleRec(aisleA07, "", map[string]string{"06": classLiftHigh}, layoutBase), true)
	got, ok := profileOf(t, s, aisleA07)
	if !ok || got.AccessClass != "" || !reflect.DeepEqual(got.LevelAccess, map[string]string{"06": classLiftHigh}) {
		t.Fatalf("read %+v, %v; want levels only", got, ok)
	}
	if c, found := got.ClassAt("01"); found {
		t.Fatalf("level 01 resolved to %q; a levels-only aisle has no default", c)
	}
}

func aisleClassOnly(t *testing.T, s LayoutStore) {
	replace(t, s, aisleRec(aisleA07, "VNA", nil, layoutBase), true)
	got, ok := profileOf(t, s, aisleA07)
	if !ok || got.AccessClass != "VNA" || len(got.LevelAccess) != 0 {
		t.Fatalf("read %+v, %v; want class VNA and no levels", got, ok)
	}
}

func aisleReplaces(t *testing.T, s LayoutStore) {
	replace(t, s, aisleRec(aisleA07, classLiftLow, map[string]string{"06": classLiftHigh}, layoutBase), true)
	replace(t, s, aisleRec(aisleA07, "", map[string]string{"02": classStep}, layoutBase.Add(time.Minute)), true)
	got, _ := profileOf(t, s, aisleA07)
	want := equipmentneed.AisleProfile{LevelAccess: map[string]string{"02": classStep}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("read %+v; the second declaration must replace the first entirely, want %+v", got, want)
	}
}

func aisleCleared(t *testing.T, s LayoutStore) {
	replace(t, s, aisleRec(aisleA07, classLiftLow, nil, layoutBase), true)
	replace(t, s, aisleRec(aisleA07, "", nil, layoutBase.Add(time.Minute)), true)
	if _, ok := profileOf(t, s, aisleA07); ok {
		t.Fatal("a cleared profile must leave no row")
	}
}

func aisleClearUnknown(t *testing.T, s LayoutStore) {
	replace(t, s, aisleRec(aisleA07, "", nil, layoutBase), false)
}

func aisleStale(t *testing.T, s LayoutStore) {
	replace(t, s, aisleRec(aisleA07, classLiftHigh, nil, layoutBase.Add(time.Hour)), true)
	replace(t, s, aisleRec(aisleA07, classStep, nil, layoutBase), false)
	got, _ := profileOf(t, s, aisleA07)
	if got.AccessClass != classLiftHigh {
		t.Fatalf("a stale declaration changed the copy to %+v", got)
	}
}

func aisleStaleClear(t *testing.T, s LayoutStore) {
	replace(t, s, aisleRec(aisleA07, classLiftHigh, nil, layoutBase.Add(time.Hour)), true)
	replace(t, s, aisleRec(aisleA07, "", nil, layoutBase), false)
	if _, ok := profileOf(t, s, aisleA07); !ok {
		t.Fatal("a stale clear deleted a newer profile")
	}
}

func aisleSameInstant(t *testing.T, s LayoutStore) {
	replace(t, s, aisleRec(aisleA07, classStep, nil, layoutBase), true)
	replace(t, s, aisleRec(aisleA07, "VNA", nil, layoutBase), true)
	if got, _ := profileOf(t, s, aisleA07); got.AccessClass != "VNA" {
		t.Fatalf("read %+v; the later delivery of the same instant wins", got)
	}
}

func aisleIsolated(t *testing.T, s LayoutStore) {
	replace(t, s, aisleRec(aisleA07, classLiftLow, nil, layoutBase), true)
	replace(t, s, aisleRec(aisleA08, "VNA", nil, layoutBase.Add(-time.Hour)), true)
	replace(t, s, aisleRec(aisleA08, "", nil, layoutBase), true)
	if got, ok := profileOf(t, s, aisleA07); !ok || got.AccessClass != classLiftLow {
		t.Fatalf("clearing %s touched %s: %+v, %v", aisleA08, aisleA07, got, ok)
	}
	if _, ok := profileOf(t, s, aisleA08); ok {
		t.Fatalf("%s was cleared and must be a miss", aisleA08)
	}
}

func aisleCopyOnRead(t *testing.T, s LayoutStore) {
	in := map[string]string{"06": classLiftHigh}
	replace(t, s, aisleRec(aisleA07, "", in, layoutBase), true)
	in["06"] = classFloor // the caller's own map must not alias the stored one
	got, _ := profileOf(t, s, aisleA07)
	got.LevelAccess["06"] = classStep
	again, _ := profileOf(t, s, aisleA07)
	if again.LevelAccess["06"] != classLiftHigh {
		t.Fatalf("the stored profile changed through an alias: %+v", again)
	}
}

func aisleResolves(t *testing.T, s LayoutStore) {
	replace(t, s, aisleRec(aisleA07, classLiftLow, map[string]string{"01": classFloor, "06": classLiftHigh}, layoutBase), true)
	p, _ := profileOf(t, s, aisleA07)
	for level, want := range map[string]string{"01": classFloor, "06": classLiftHigh, "03": classLiftLow} {
		if got, ok := p.ClassAt(level); !ok || got != want {
			t.Errorf("level %s resolved to %q, %v; want %q", level, got, ok, want)
		}
	}
}

func slotRec(code, unit string, at time.Time) ports.SlotHandlingUnitRecord {
	return ports.SlotHandlingUnitRecord{LocationCode: code, HandlingUnit: unit, At: at}
}

func setSlot(t *testing.T, s LayoutStore, rec ports.SlotHandlingUnitRecord, wantChanged bool) {
	t.Helper()
	changed, err := s.SetSlotHandlingUnit(context.Background(), rec)
	must(t, err)
	if changed != wantChanged {
		t.Fatalf("SetSlotHandlingUnit(%s=%s) changed = %v, want %v", rec.LocationCode, rec.HandlingUnit, changed, wantChanged)
	}
}

func removeSlot(t *testing.T, s LayoutStore, code string, at time.Time, wantChanged bool) {
	t.Helper()
	changed, err := s.RemoveSlot(context.Background(), code, at)
	must(t, err)
	if changed != wantChanged {
		t.Fatalf("RemoveSlot(%s) changed = %v, want %v", code, changed, wantChanged)
	}
}

func unitOf(t *testing.T, s LayoutStore, code string) (string, bool) {
	t.Helper()
	u, ok, err := s.HandlingUnitOf(context.Background(), code)
	must(t, err)
	return u, ok
}

func unknownSlot(t *testing.T, s LayoutStore) {
	if u, ok := unitOf(t, s, slotL06); ok || u != "" {
		t.Fatalf("empty copy answered %q, %v; want a miss", u, ok)
	}
}

func slotReplaces(t *testing.T, s LayoutStore) {
	setSlot(t, s, slotRec(slotL06, unitCase, layoutBase), true)
	setSlot(t, s, slotRec(slotL06, unitPallet, layoutBase.Add(time.Minute)), true)
	if u, ok := unitOf(t, s, slotL06); !ok || u != unitPallet {
		t.Fatalf("read %q, %v; want PALLET", u, ok)
	}
}

func slotStale(t *testing.T, s LayoutStore) {
	setSlot(t, s, slotRec(slotL06, unitPallet, layoutBase.Add(time.Hour)), true)
	setSlot(t, s, slotRec(slotL06, "EACH", layoutBase), false)
	if u, _ := unitOf(t, s, slotL06); u != unitPallet {
		t.Fatalf("a stale unit changed the copy to %q", u)
	}
}

func slotRemoved(t *testing.T, s LayoutStore) {
	setSlot(t, s, slotRec(slotL06, unitPallet, layoutBase), true)
	removeSlot(t, s, slotL06, layoutBase.Add(time.Minute), true)
	if _, ok := unitOf(t, s, slotL06); ok {
		t.Fatal("a decommissioned slot must leave no row")
	}
}

func slotRemoveUnknown(t *testing.T, s LayoutStore) {
	removeSlot(t, s, slotL06, layoutBase, false)
}

func slotStaleRemoval(t *testing.T, s LayoutStore) {
	setSlot(t, s, slotRec(slotL06, unitPallet, layoutBase.Add(time.Hour)), true)
	removeSlot(t, s, slotL06, layoutBase, false)
	if _, ok := unitOf(t, s, slotL06); !ok {
		t.Fatal("a stale removal deleted a newer unit")
	}
}

func slotIsolated(t *testing.T, s LayoutStore) {
	setSlot(t, s, slotRec(slotL06, unitPallet, layoutBase), true)
	setSlot(t, s, slotRec(slotL01, unitCase, layoutBase), true)
	removeSlot(t, s, slotL01, layoutBase.Add(time.Minute), true)
	if u, ok := unitOf(t, s, slotL06); !ok || u != unitPallet {
		t.Fatalf("removing %s touched %s: %q, %v", slotL01, slotL06, u, ok)
	}
	if _, ok := unitOf(t, s, slotL01); ok {
		t.Fatalf("%s was removed and must be a miss", slotL01)
	}
}
