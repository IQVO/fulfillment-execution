package main

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// EQUIPMENT_WAIT_GRACE (ADR 0079): a positive Go duration, five minutes when
// unset; a typo fails the boot naming the variable, in every mode, before the
// flip.
func TestLoadEquipmentBootConfig_WaitGrace(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want time.Duration
	}{
		{"", 5 * time.Minute},
		{"   ", 5 * time.Minute},
		{"300s", 5 * time.Minute},
		{"90s", 90 * time.Second},
		{" 10m ", 10 * time.Minute},
		{"1ns", time.Nanosecond},
	} {
		cfg, err := loadEquipmentBootConfig(validEnv(map[string]string{"EQUIPMENT_WAIT_GRACE": tc.raw}))
		if err != nil || cfg.waitGrace != tc.want {
			t.Fatalf("grace %q: got %v, %v; want %v, nil", tc.raw, cfg.waitGrace, err, tc.want)
		}
	}
}

func TestLoadEquipmentBootConfig_BadWaitGraceNamesTheVariableInEveryMode(t *testing.T) {
	for _, mode := range []string{"", "off", "shadow", "on"} {
		for _, raw := range []string{"abc", "5", "0s", "-5m", "1h30", "five minutes"} {
			_, err := loadEquipmentBootConfig(validEnv(map[string]string{
				"EQUIPMENT_REQUIREMENTS": mode, "EQUIPMENT_WAIT_GRACE": raw,
				"FACILITY_LAYOUT_CONSUMER_GROUP": "g1", "EQUIPMENT_CONSUMER_GROUP": "g2",
			}))
			if err == nil || !strings.Contains(err.Error(), "EQUIPMENT_WAIT_GRACE") || !strings.Contains(err.Error(), "positive") {
				t.Fatalf("mode %q grace %q: err = %v, want it to name EQUIPMENT_WAIT_GRACE and a positive duration", mode, raw, err)
			}
		}
	}
}

// The grace is reported together with a typo in the other variables.
func TestLoadEquipmentBootConfig_WaitGraceIsReportedWithTheOtherProblems(t *testing.T) {
	_, err := loadEquipmentBootConfig(validEnv(map[string]string{"EQUIPMENT_REQUIREMENTS": "maybe", "EQUIPMENT_WAIT_GRACE": "x"}))
	if err == nil || !strings.Contains(err.Error(), "EQUIPMENT_REQUIREMENTS") || !strings.Contains(err.Error(), "EQUIPMENT_WAIT_GRACE") {
		t.Fatalf("err = %v, want both variables named", err)
	}
}

// Off builds nothing: no sweep, whatever else is around. Shadow and on build
// it over the copy the claim reads, the storage repositories, the publisher and
// clock run() built, the policy, the grace and a counter.
func TestBuildEquipmentCopy_TheWaitSweepIsBuiltOnlyWhenEnabled(t *testing.T) {
	off, err := buildEquipmentCopy(equipmentBootConfig{mode: equipmentOff, waitGrace: time.Minute}, storageAdapters{}, testRelease(), []string{"broker:9092"}, quietLogger())
	if err != nil || off.sweep != nil {
		t.Fatalf("off: sweep = %v, err = %v; want nothing built", off.sweep, err)
	}
	for _, mode := range []equipmentMode{equipmentShadow, equipmentOn} {
		checkWaitSweepWiring(t, mode)
	}
}

func checkWaitSweepWiring(t *testing.T, mode equipmentMode) {
	t.Helper()
	rel := testRelease()
	storage := lazyStorage(t)
	storage.taskRepo = memory.NewTaskRepo()
	w, err := buildEquipmentCopy(equipmentBootConfig{mode: mode, equipmentGroup: "g", sites: []string{"WH1"}, waitGrace: 7 * time.Minute}, storage, rel, []string{"broker:9092"}, quietLogger())
	if err != nil {
		t.Fatalf("%s: %v", mode, err)
	}
	defer w.close()
	s := w.sweep
	if s == nil {
		t.Fatalf("%s: no wait sweep built", mode)
	}
	if s.Policy.Mode != usecases.EquipmentMode(mode) || !reflect.DeepEqual(s.Policy.Sites, []string{"WH1"}) {
		t.Errorf("%s: policy = %+v", mode, s.Policy)
	}
	if s.Grace != 7*time.Minute {
		t.Errorf("%s: grace = %v, want 7m", mode, s.Grace)
	}
	if s.Tasks != storage.taskRepo || s.Publisher != rel.publisher || s.Clock != rel.clock {
		t.Errorf("%s: the sweep must use the storage repositories, the publisher and the clock run() built", mode)
	}
	if any(s.Sites) != any(w.grants) {
		t.Errorf("%s: the sweep must read the same copy the claim reads", mode)
	}
	if s.Observer == nil {
		t.Errorf("%s: no observer, stalls would go uncounted", mode)
	}
}

// The real wiring (lookupSources, the function run() calls): off hands the HTTP
// layer no sweep, shadow and on hand it one.
func TestLookupSources_TheWaitSweepFollowsThePolicy(t *testing.T) {
	cfg, err := loadBootConfig(validEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	wired, closeAll, err := lookupSources(cfg, lazyStorage(t), testRelease(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	if wired.equipment.sweep != nil {
		t.Fatal("policy off built a wait sweep")
	}
	closeAll()
	cfg, err = loadBootConfig(validEnv(map[string]string{"EQUIPMENT_REQUIREMENTS": "on", "FACILITY_LAYOUT_CONSUMER_GROUP": "g-layout", "EQUIPMENT_CONSUMER_GROUP": "g-equip", "EQUIPMENT_WAIT_GRACE": "2m"}))
	if err != nil {
		t.Fatal(err)
	}
	wired, closeAll, err = lookupSources(cfg, lazyStorage(t), testRelease(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	defer closeAll()
	if wired.equipment.sweep == nil || wired.equipment.sweep.Grace != 2*time.Minute {
		t.Fatalf("policy on must build the wait sweep with the grace: %+v", wired.equipment.sweep)
	}
}
