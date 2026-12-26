package main

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/layoutcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
)

func TestParseLayoutConsumerGroup(t *testing.T) {
	cases := []struct {
		name    string
		mode    equipmentMode
		raw     string
		want    string
		wantErr string
	}{
		{"off needs none", equipmentOff, "", "", ""},
		{"off ignores a blank", equipmentOff, "   ", "", ""},
		{"off keeps a value without using it", equipmentOff, " g ", "g", ""},
		{"shadow requires it", equipmentShadow, "", "", "FACILITY_LAYOUT_CONSUMER_GROUP is required"},
		{"on requires it", equipmentOn, "  ", "", "FACILITY_LAYOUT_CONSUMER_GROUP is required"},
		{"shadow trims it", equipmentShadow, " fulfillment-execution-facility-layout ", "fulfillment-execution-facility-layout", ""},
		{"on takes it", equipmentOn, "g", "g", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseLayoutConsumerGroup(tc.mode, tc.raw)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want it to contain %q", err, tc.wantErr)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("got %q, %v; want %q", got, err, tc.want)
			}
		})
	}
}

// The group is a boot error only once the policy is shadow or on, and it is
// reported with the other problems (never alone hiding a typo elsewhere).
func TestLoadBootConfig_LayoutConsumerGroup(t *testing.T) {
	if _, err := loadBootConfig(validEnv(nil)); err != nil {
		t.Fatalf("legacy environment (no equipment variable, no layout group): %v", err)
	}
	for _, mode := range []string{"shadow", "on"} {
		_, err := loadBootConfig(validEnv(map[string]string{"EQUIPMENT_REQUIREMENTS": mode}))
		if err == nil || !strings.Contains(err.Error(), "FACILITY_LAYOUT_CONSUMER_GROUP") {
			t.Fatalf("%s without the group: err = %v, want it to name FACILITY_LAYOUT_CONSUMER_GROUP", mode, err)
		}
		cfg, err := loadBootConfig(validEnv(map[string]string{"EQUIPMENT_REQUIREMENTS": mode, "FACILITY_LAYOUT_CONSUMER_GROUP": "g-layout", "EQUIPMENT_CONSUMER_GROUP": "g-equip"}))
		if err != nil || cfg.equipment.layoutGroup != "g-layout" || string(cfg.equipment.mode) != mode {
			t.Fatalf("%s with the group: cfg = %+v, err = %v", mode, cfg.equipment, err)
		}
	}
	_, err := loadBootConfig(validEnv(map[string]string{"EQUIPMENT_REQUIREMENTS": "shadow", "EQUIPMENT_REQUIREMENTS_SITES": "A,,B"}))
	if err == nil || !strings.Contains(err.Error(), "FACILITY_LAYOUT_CONSUMER_GROUP") || !strings.Contains(err.Error(), "EQUIPMENT_REQUIREMENTS_SITES") {
		t.Fatalf("err = %v, want both problems reported at once", err)
	}
}

// Legacy unchanged: with the policy off the layout copy builds NOTHING. Not a
// consumer, not a store, not a read side, and no database is needed (a storage
// without a pool is not an error: nothing is touched).
func TestBuildLayoutCopy_OffBuildsNothing(t *testing.T) {
	for _, group := range []string{"", "g-ignored"} {
		w, err := buildLayoutCopy(equipmentBootConfig{mode: equipmentOff, layoutGroup: group}, storageAdapters{}, []string{"broker:9092"}, quietLogger())
		if err != nil {
			t.Fatalf("off must never fail: %v", err)
		}
		if w.enabled() || w.consumer != nil || w.aisles != nil || w.slots != nil {
			t.Fatalf("off built %+v", w)
		}
		w.close() // safe on the zero value
	}
}

func TestBuildLayoutCopy_ShadowAndOnBuildThePostgresCopyAndTheConsumer(t *testing.T) {
	for _, mode := range []equipmentMode{equipmentShadow, equipmentOn} {
		w, err := buildLayoutCopy(equipmentBootConfig{mode: mode, layoutGroup: "g-layout"}, lazyStorage(t), []string{"broker:9092"}, quietLogger())
		if err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		if !w.enabled() || w.consumer == nil {
			t.Fatalf("%s must build the consumer", mode)
		}
		if _, ok := w.aisles.(*layoutcopy.PostgresStore); !ok {
			t.Fatalf("%s: aisle lookup = %T, want *PostgresStore", mode, w.aisles)
		}
		if _, ok := w.slots.(*layoutcopy.PostgresStore); !ok {
			t.Fatalf("%s: slot lookup = %T, want *PostgresStore", mode, w.slots)
		}
		w.close()
	}
}

func TestBuildLayoutCopy_WithoutPostgresIsABootErrorOnceEnabled(t *testing.T) {
	_, err := buildLayoutCopy(equipmentBootConfig{mode: equipmentShadow, layoutGroup: "g"}, storageAdapters{processedEvents: memory.NewProcessedEventsRepo()}, []string{"broker:9092"}, quietLogger())
	if !errors.Is(err, errNoDatabase) {
		t.Fatalf("err = %v, want errNoDatabase: there is no in-memory layout copy at runtime", err)
	}
}

func TestStartFacilityLayoutConsumer_DisabledHasNoLoopToWatch(t *testing.T) {
	if done := startFacilityLayoutConsumer(layoutCopyWiring{}, t.Context(), quietLogger()); done != nil {
		t.Fatal("a disabled consumer has no done channel: it must not be watched for death or awaited at shutdown")
	}
}

// The real wiring (lookupSources, the function run() calls): off yields no
// layout consumer, shadow and on yield one.
func TestLookupSources_LayoutCopyFollowsThePolicy(t *testing.T) {
	cfg, err := loadBootConfig(validEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	wired, closeAll, err := lookupSources(cfg, lazyStorage(t), testRelease(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	if wired.layout.enabled() || wired.layout.consumer != nil {
		t.Fatalf("policy off built a layout consumer: %+v", wired.layout)
	}
	closeAll()

	cfg, err = loadBootConfig(validEnv(map[string]string{"EQUIPMENT_REQUIREMENTS": "shadow", "FACILITY_LAYOUT_CONSUMER_GROUP": "g-layout", "EQUIPMENT_CONSUMER_GROUP": "g-equip"}))
	if err != nil {
		t.Fatal(err)
	}
	wired, closeAll, err = lookupSources(cfg, lazyStorage(t), testRelease(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	defer closeAll()
	if !wired.layout.enabled() {
		t.Fatal("policy shadow must build the layout consumer")
	}
}

// The consumer joins the shutdown order and the death watch (ADR 0057) only
// when it exists; off, the plan is exactly the one without it.
func TestBackgroundPlan_LayoutConsumerJoinsOnlyWhenEnabled(t *testing.T) {
	base := backgroundLoops{
		stopRelay: func() {}, cancelConsumer: func() {}, relayDone: closedChan(), workReleased: closedChan(), catalogue: closedChan(),
		lookups: lookupConsumers{classification: closedChan(), interleaving: closedChan(), packView: closedChan()},
	}
	_, offLoops := base.plan()
	for _, l := range offLoops {
		if strings.Contains(l.name, "facility") {
			t.Fatalf("policy off must not watch %q", l.name)
		}
	}
	offStages, _ := base.plan()
	<-offStages[0].done // a nil layout channel must not hang the consumers stage

	on := base
	layoutDone := make(chan struct{})
	on.lookups.layout = layoutDone
	onStages, onLoops := on.plan()
	watched := false
	for _, l := range onLoops {
		watched = watched || l.name == "facility-layout consumer"
	}
	if !watched {
		t.Fatal("an enabled layout consumer must be watched for death")
	}
	select {
	case <-onStages[0].done:
		t.Fatal("the consumers stage must wait for the layout consumer")
	case <-time.After(50 * time.Millisecond):
	}
	close(layoutDone)
	select {
	case <-onStages[0].done:
	case <-time.After(2 * time.Second):
		t.Fatal("the consumers stage did not finish once the layout consumer stopped")
	}
	if !reflect.DeepEqual(planNames(offStages), planNames(onStages)) {
		t.Fatalf("stage order changed: %v vs %v", planNames(offStages), planNames(onStages))
	}
}
