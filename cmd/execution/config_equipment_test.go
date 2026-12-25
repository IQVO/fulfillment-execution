package main

import (
	"reflect"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

func TestParseEquipmentBootConfig_Modes(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want equipmentMode
	}{
		{"", equipmentOff},
		{"off", equipmentOff},
		{"shadow", equipmentShadow},
		{"on", equipmentOn},
	} {
		cfg, err := parseEquipmentBootConfig(tc.raw, "")
		if err != nil || cfg.mode != tc.want {
			t.Fatalf("mode %q: got %q, %v; want %q, nil", tc.raw, cfg.mode, err, tc.want)
		}
	}
}

// A rule switch: a typo must fail the boot naming the variable, never run
// the default off while the operator believes otherwise. Spelling is exact
// (no case folding, no trimming), like CLAIM_REQUIRES_CHECKIN.
func TestParseEquipmentBootConfig_BadModeNamesTheVariable(t *testing.T) {
	for _, raw := range []string{"ON", "Off", "true", "1", "enabled", " on", "on ", " ", "shadow,on"} {
		_, err := parseEquipmentBootConfig(raw, "")
		if err == nil || !strings.HasPrefix(err.Error(), "EQUIPMENT_REQUIREMENTS: ") ||
			!strings.Contains(err.Error(), `"`+raw+`"`) || !strings.Contains(err.Error(), "off, shadow or on") {
			t.Fatalf("mode %q: err = %v", raw, err)
		}
	}
}

func TestParseEquipmentBootConfig_Sites(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
		want []string
	}{
		{"unset", "", nil},
		{"blank is empty", "   ", nil},
		{"one", "WH1", []string{"WH1"}},
		{"trimmed", " WH1 , WH2\t", []string{"WH1", "WH2"}},
		{"order kept", "WH2,WH1", []string{"WH2", "WH1"}},
		{"duplicates collapse", "WH1,WH2,WH1", []string{"WH1", "WH2"}},
		{"case is kept", "wh1,WH1", []string{"wh1", "WH1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parseEquipmentBootConfig("on", tc.raw)
			if err != nil || !reflect.DeepEqual(cfg.sites, tc.want) {
				t.Fatalf("sites %q: got %#v, %v; want %#v, nil", tc.raw, cfg.sites, err, tc.want)
			}
		})
	}
}

func TestParseEquipmentBootConfig_EmptyEntryIsRefused(t *testing.T) {
	for _, raw := range []string{",", "WH1,", ",WH1", "WH1,,WH2", "WH1, ,WH2", "WH1,\t"} {
		_, err := parseEquipmentBootConfig("on", raw)
		if err == nil || !strings.HasPrefix(err.Error(), "EQUIPMENT_REQUIREMENTS_SITES: ") ||
			!strings.Contains(err.Error(), "empty entry") {
			t.Fatalf("sites %q: err = %v", raw, err)
		}
	}
}

// The list is checked in every mode so a typo fails before the flip, not
// at it; with the mode off it is then inert.
func TestParseEquipmentBootConfig_SitesAreCheckedInEveryMode(t *testing.T) {
	for _, mode := range []string{"", "off", "shadow", "on"} {
		if _, err := parseEquipmentBootConfig(mode, "WH1,,WH2"); err == nil {
			t.Fatalf("mode %q: an empty entry must be refused", mode)
		}
	}
}

func TestParseEquipmentBootConfig_BothProblemsAreReported(t *testing.T) {
	_, err := parseEquipmentBootConfig("maybe", "WH1,,WH2")
	if err == nil || !strings.Contains(err.Error(), "EQUIPMENT_REQUIREMENTS:") ||
		!strings.Contains(err.Error(), "EQUIPMENT_REQUIREMENTS_SITES:") {
		t.Fatalf("err = %v, want both variables named", err)
	}
}

// Empty with shadow or on means every site (ADR 0072, decision 11); a task
// with no determinable site is never subject; off subjects nothing.
func TestEquipmentBootConfig_AppliesToSite(t *testing.T) {
	cfg := func(mode, sites string) equipmentBootConfig {
		c, err := parseEquipmentBootConfig(mode, sites)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	for _, tc := range []struct {
		name string
		cfg  equipmentBootConfig
		site string
		want bool
	}{
		{"off, empty list", cfg("off", ""), "WH1", false},
		{"off, listed", cfg("off", "WH1"), "WH1", false},
		{"unset mode", cfg("", "WH1"), "WH1", false},
		{"shadow, empty list is every site", cfg("shadow", ""), "WH1", true},
		{"on, empty list is every site", cfg("on", ""), "ANY", true},
		{"on, listed", cfg("on", "WH1,WH2"), "WH2", true},
		{"on, not listed", cfg("on", "WH1,WH2"), "WH3", false},
		{"on, case-sensitive", cfg("on", "WH1"), "wh1", false},
		{"shadow, listed", cfg("shadow", "WH1"), "WH1", true},
		{"shadow, not listed", cfg("shadow", "WH1"), "WH2", false},
		{"no site, empty list", cfg("on", ""), "", false},
		{"no site, listed", cfg("on", "WH1"), "", false},
	} {
		if got := tc.cfg.appliesToSite(tc.site); got != tc.want {
			t.Errorf("%s: appliesToSite(%q) = %v, want %v", tc.name, tc.site, got, tc.want)
		}
	}
}

// Property: a comma list of non-empty, comma-free, trimmed ids parses to
// those ids deduplicated in first-seen order, whatever the padding.
func TestParseEquipmentBootConfig_SitesProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ids := rapid.SliceOfN(rapid.StringMatching(`[A-Za-z0-9]{1,6}`), 1, 6).Draw(t, "ids")
		pad := rapid.StringMatching(`[ \t]{0,2}`)
		parts := make([]string, len(ids))
		for i, id := range ids {
			parts[i] = pad.Draw(t, "left") + id + pad.Draw(t, "right")
		}
		var want []string
		seen := map[string]bool{}
		for _, id := range ids {
			if !seen[id] {
				seen[id] = true
				want = append(want, id)
			}
		}
		cfg, err := parseEquipmentBootConfig("shadow", strings.Join(parts, ","))
		if err != nil || !reflect.DeepEqual(cfg.sites, want) {
			t.Fatalf("got %#v, %v; want %#v", cfg.sites, err, want)
		}
		for _, id := range ids {
			if !cfg.appliesToSite(id) {
				t.Fatalf("listed site %q is not subject", id)
			}
		}
	})
}

// Property: any mode string outside the three spellings is refused and
// names the variable; the three are accepted.
func TestParseEquipmentBootConfig_ModeProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		raw := rapid.String().Draw(t, "raw")
		_, err := parseEquipmentBootConfig(raw, "")
		ok := raw == "" || raw == "off" || raw == "shadow" || raw == "on"
		if ok != (err == nil) {
			t.Fatalf("mode %q: err = %v", raw, err)
		}
		if err != nil && !strings.Contains(err.Error(), "EQUIPMENT_REQUIREMENTS") {
			t.Fatalf("mode %q: error does not name the variable: %v", raw, err)
		}
	})
}

// Legacy unchanged: with neither variable set the boot succeeds, the
// policy is off, and no site is subject; the two variables are not
// required, and loadBootConfig never asks for anything else of them.
func TestLoadBootConfig_EquipmentRequirementsUnsetIsLegacy(t *testing.T) {
	cfg, err := loadBootConfig(validEnv(nil))
	if err != nil {
		t.Fatalf("boot with no equipment variable must succeed: %v", err)
	}
	if cfg.equipment.mode != equipmentOff || cfg.equipment.sites != nil {
		t.Fatalf("equipment = %+v, want off with no sites", cfg.equipment)
	}
	if cfg.equipment.appliesToSite("WH1") {
		t.Fatal("the default policy must not subject any site")
	}
	explicit, err := loadBootConfig(validEnv(map[string]string{"EQUIPMENT_REQUIREMENTS": "off", "EQUIPMENT_REQUIREMENTS_SITES": ""}))
	if err != nil || !reflect.DeepEqual(explicit, cfg) {
		t.Fatalf("explicit off/empty must equal the unset config: %+v, %v", explicit, err)
	}
}

// The new variables change nothing else in the parsed configuration.
func TestLoadBootConfig_EquipmentRequirementsLeaveTheRestAlone(t *testing.T) {
	base, err := loadBootConfig(validEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	on, err := loadBootConfig(validEnv(map[string]string{"EQUIPMENT_REQUIREMENTS": "on", "EQUIPMENT_REQUIREMENTS_SITES": "WH1, WH2", "FACILITY_LAYOUT_CONSUMER_GROUP": "g-layout", "EQUIPMENT_CONSUMER_GROUP": "g-equip"}))
	if err != nil {
		t.Fatal(err)
	}
	if on.equipment.mode != equipmentOn || !reflect.DeepEqual(on.equipment.sites, []string{"WH1", "WH2"}) {
		t.Fatalf("equipment = %+v", on.equipment)
	}
	if on.equipment.layoutGroup != "g-layout" {
		t.Fatalf("layout group = %q", on.equipment.layoutGroup)
	}
	on.equipment = base.equipment
	if !reflect.DeepEqual(on, base) {
		t.Fatalf("setting the equipment policy changed another field:\n%+v\n%+v", on, base)
	}
}

func TestLoadBootConfig_EquipmentRequirementsErrorsNameTheirVariable(t *testing.T) {
	for _, tc := range []struct {
		set  map[string]string
		want string
	}{
		{map[string]string{"EQUIPMENT_REQUIREMENTS": "enforce"}, `invalid configuration: EQUIPMENT_REQUIREMENTS: "enforce" is not off, shadow or on`},
		{map[string]string{"EQUIPMENT_REQUIREMENTS_SITES": "WH1,,WH2"}, "EQUIPMENT_REQUIREMENTS_SITES: empty entry"},
	} {
		_, err := loadBootConfig(validEnv(tc.set))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%v: err = %v, want it to contain %q", tc.set, err, tc.want)
		}
	}
}
