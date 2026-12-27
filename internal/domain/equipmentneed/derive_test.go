package equipmentneed_test

import (
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/equipmentneed"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

const (
	aisleHigh = "WH1-STOR-AMB-A07"
	locL06    = "WH1-STOR-AMB-A07-03-06-B" // level 06 of A07
	locL01    = "WH1-STOR-AMB-A07-03-01-A" // level 01 of A07
	locOther  = "WH1-STOR-AMB-A08-01-01-A" // an aisle with no profile
)

// fakeLayout is an in-memory LayoutView that records what Derive asked it.
type fakeLayout struct {
	profiles    map[string]equipmentneed.AisleProfile
	units       map[string]string
	unitLookups []string
}

func (f *fakeLayout) AccessClassOf(aisleId, level string) (string, bool) {
	p, ok := f.profiles[aisleId]
	if !ok {
		return "", false
	}
	return p.ClassAt(level)
}

func (f *fakeLayout) HandlingUnitOf(code string) (string, bool) {
	f.unitLookups = append(f.unitLookups, code)
	u, ok := f.units[code]
	return u, ok
}

func highBay() *fakeLayout {
	return &fakeLayout{
		profiles: map[string]equipmentneed.AisleProfile{
			aisleHigh: {AccessClass: "FLOOR", LevelAccess: map[string]string{"06": "LIFT_HIGH", "03": "STEP"}},
		},
		units: map[string]string{locL06: "PALLET", locL01: "CASE"},
	}
}

func names(set shared.CapabilitySet) []string {
	out := make([]string, 0, len(set))
	for c := range set {
		out = append(out, string(c))
	}
	slices.Sort(out)
	return out
}

func TestDerive_Table(t *testing.T) {
	tests := []struct {
		name string
		typ  task.Type
		locs []string
		want []string
	}{
		{"replenish from a high pallet slot to a floor slot", task.Replenish, []string{locL06, locL01}, []string{"access:LIFT_HIGH", "hu:pallet"}},
		{"replenish between floor levels", task.Replenish, []string{locL01, locL01}, nil},
		{"relocate off a high pallet slot", task.Relocate, []string{locL06}, []string{"access:LIFT_HIGH", "hu:pallet"}},
		{"pick at a high level takes access but never a handling unit", task.Pick, []string{locL06}, []string{"access:LIFT_HIGH"}},
		{"pick at a floor level takes nothing", task.Pick, []string{locL01}, nil},
		{"break case at a high level takes access only", task.BreakCase, []string{locL06}, []string{"access:LIFT_HIGH"}},
		{"a step level", task.Pick, []string{"WH1-STOR-AMB-A07-03-03-A"}, []string{"access:STEP"}},
		{"an aisle with no profile is legacy", task.Replenish, []string{locOther}, nil},
		{"a bin that is not a location code is legacy", task.Replenish, []string{"FWD-A", "RSV-1"}, nil},
		{"a six-segment bin is legacy", task.Replenish, []string{"WH1-FWD-A01-01-03-A"}, nil},
		{"no locations is legacy", task.Replenish, nil, nil},
		{"the type only decides the handling need, locations are the caller's", task.Pack, []string{locL06}, []string{"access:LIFT_HIGH"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := names(equipmentneed.Derive(tt.typ, tt.locs, highBay()))
			if len(got) == 0 && len(tt.want) == 0 {
				return
			}
			if !slices.Equal(got, tt.want) {
				t.Fatalf("Derive = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestDerive_HandlingUnitOnlyForReplenishAndRelocate(t *testing.T) {
	layout := highBay()
	for _, typ := range []task.Type{task.Pick, task.BreakCase, task.Pack, task.Slam, task.Rebin} {
		layout.unitLookups = nil
		_ = equipmentneed.Derive(typ, []string{locL06}, layout)
		if len(layout.unitLookups) != 0 {
			t.Errorf("%s must never consult the slot handling unit, looked up %v", typ, layout.unitLookups)
		}
	}
	layout.unitLookups = nil
	_ = equipmentneed.Derive(task.Relocate, []string{locL06, locL01}, layout)
	if !slices.Equal(layout.unitLookups, []string{locL06, locL01}) {
		t.Errorf("RELOCATE looks up each location in order, got %v", layout.unitLookups)
	}
}

func TestDerive_OnlyPalletDerivesAHandlingNeed(t *testing.T) {
	for _, unit := range []string{"EACH", "CASE", "", "pallet", "PALLETS"} {
		layout := &fakeLayout{units: map[string]string{locL01: unit}}
		got := equipmentneed.Derive(task.Replenish, []string{locL01}, layout)
		if len(got) != 0 {
			t.Errorf("handling unit %q derived %v", unit, names(got))
		}
	}
}

func TestDerive_FloorDerivesNothingAndEmptyClassIsAbsent(t *testing.T) {
	for _, class := range []string{"FLOOR", ""} {
		layout := &fakeLayout{profiles: map[string]equipmentneed.AisleProfile{aisleHigh: {AccessClass: class}}}
		if got := equipmentneed.Derive(task.Pick, []string{locL06}, layout); len(got) != 0 {
			t.Errorf("class %q derived %v", class, names(got))
		}
	}
}

// A class this service does not know yet still derives its own need: an unmet need is visible at
// claim, a silent gap is not. Only a malformed token is ignored.
func TestDerive_UnknownButWellFormedClassDerives_MalformedIsIgnored(t *testing.T) {
	for class, want := range map[string]bool{"LIFT_ULTRA": true, "VNA": true, "X1": true, "lift_high": false, "LIFT HIGH": false, "1ABC": false, "A:B": false, "_X": false, "access:VNA": false, "A": true, "Z": true, "AZ": true, "A0": true, "Z9": true, "A_": true, "@": false, "[": false, "A@": false, "A[": false, "A/": false, "A:": false, "A-": false, "A`": false, "A{": false} {
		layout := &fakeLayout{profiles: map[string]equipmentneed.AisleProfile{aisleHigh: {AccessClass: class}}}
		got := equipmentneed.Derive(task.Pick, []string{locL06}, layout)
		if (len(got) == 1) != want {
			t.Errorf("class %q: derived %v, want derived=%v", class, names(got), want)
		}
	}
}

func TestDerive_NilLayoutIsLegacy(t *testing.T) {
	if got := equipmentneed.Derive(task.Replenish, []string{locL06}, nil); len(got) != 0 {
		t.Fatalf("a nil layout derived %v", names(got))
	}
}

func TestAisleProfile_ClassAt(t *testing.T) {
	p := equipmentneed.AisleProfile{AccessClass: "STEP", LevelAccess: map[string]string{"06": "LIFT_HIGH", "02": "FLOOR", "09": ""}}
	tests := []struct {
		level string
		want  string
		ok    bool
	}{
		{"06", "LIFT_HIGH", true}, // the level wins
		{"02", "FLOOR", true},     // an explicit FLOOR level wins over the aisle default
		{"09", "STEP", true},      // an empty level entry falls back to the aisle
		{"01", "STEP", true},      // an unlisted level falls back to the aisle
	}
	for _, tt := range tests {
		got, ok := p.ClassAt(tt.level)
		if got != tt.want || ok != tt.ok {
			t.Errorf("ClassAt(%q) = (%q, %v), want (%q, %v)", tt.level, got, ok, tt.want, tt.ok)
		}
	}
	if got, ok := (equipmentneed.AisleProfile{}).ClassAt("01"); ok || got != "" {
		t.Errorf("an empty profile has no class, got (%q, %v)", got, ok)
	}
	onlyLevels := equipmentneed.AisleProfile{LevelAccess: map[string]string{"06": "VNA"}}
	if _, ok := onlyLevels.ClassAt("01"); ok {
		t.Error("an unlisted level of a profile with no aisle class has no class")
	}
	if got, ok := onlyLevels.ClassAt("06"); !ok || got != "VNA" {
		t.Errorf("ClassAt(06) = (%q, %v)", got, ok)
	}
}

// ---- properties ----

func genLayout(t *rapid.T) (*fakeLayout, []string) {
	classes := []string{"", "FLOOR", "STEP", "LIFT_LOW", "LIFT_HIGH", "VNA"}
	units := []string{"EACH", "CASE", "PALLET"}
	levels := []string{"01", "02", "03", "06"}
	l := &fakeLayout{profiles: map[string]equipmentneed.AisleProfile{}, units: map[string]string{}}
	var codes []string
	for _, aisle := range []string{"WH1-STOR-AMB-A01", "WH1-STOR-AMB-A02"} {
		p := equipmentneed.AisleProfile{AccessClass: rapid.SampledFrom(classes).Draw(t, "aisle class"), LevelAccess: map[string]string{}}
		for _, lv := range levels {
			if rapid.Bool().Draw(t, "level entry") {
				p.LevelAccess[lv] = rapid.SampledFrom(classes).Draw(t, "level class")
			}
			code := aisle + "-01-" + lv + "-A"
			codes = append(codes, code)
			if rapid.Bool().Draw(t, "slot row") {
				l.units[code] = rapid.SampledFrom(units).Draw(t, "unit")
			}
		}
		if rapid.Bool().Draw(t, "profile row") {
			l.profiles[aisle] = p
		}
	}
	return l, codes
}

func TestDerive_Properties(t *testing.T) {
	types := []task.Type{task.Pick, task.Replenish, task.Relocate, task.BreakCase, task.Pack}
	rapid.Check(t, func(t *rapid.T) {
		layout, codes := genLayout(t)
		typ := rapid.SampledFrom(types).Draw(t, "type")
		pick := func(label string) []string {
			return rapid.SliceOf(rapid.SampledFrom(codes)).Draw(t, label)
		}
		a, b := pick("a"), pick("b")
		both := slices.Concat(a, b)

		got := equipmentneed.Derive(typ, both, layout)
		// every derived capability is a namespaced need, never a path capability, never FLOOR
		for c := range got {
			if !c.IsEquipmentNeed() || c == "access:FLOOR" {
				t.Fatalf("unexpected derived capability %q", c)
			}
			if typ == task.Pick && c == "hu:pallet" {
				t.Fatalf("a PICK derived %q", c)
			}
		}
		// union: deriving over a list is the union of deriving over its parts
		union := shared.NewCapabilitySet()
		for c := range equipmentneed.Derive(typ, a, layout) {
			union[c] = struct{}{}
		}
		for c := range equipmentneed.Derive(typ, b, layout) {
			union[c] = struct{}{}
		}
		if !slices.Equal(names(got), names(union)) {
			t.Fatalf("Derive(a++b)=%v, union=%v", names(got), names(union))
		}
		// order does not matter
		rev := slices.Clone(both)
		slices.Reverse(rev)
		if !slices.Equal(names(equipmentneed.Derive(typ, rev, layout)), names(got)) {
			t.Fatal("derivation depends on the order of the locations")
		}
		// legacy: with an empty layout nothing is derived
		if d := equipmentneed.Derive(typ, both, &fakeLayout{}); len(d) != 0 {
			t.Fatalf("an empty layout derived %v", names(d))
		}
	})
}

func TestPropDerive_GarbageLocationsNeverDerive(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		code := rapid.StringMatching(`[A-Za-z0-9 :_-]{0,30}`).Draw(t, "code")
		layout := highBay()
		got := equipmentneed.Derive(task.Replenish, []string{code}, layout)
		if _, ok := shared.AisleOfLocationCode(code); !ok && len(got) != 0 {
			t.Fatalf("%q is not a location code but derived %v", code, names(got))
		}
	})
}
