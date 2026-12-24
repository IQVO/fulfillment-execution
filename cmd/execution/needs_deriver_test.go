package main

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/layoutcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/equipmentneed"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// panicCopy fails loudly when a layout copy is read.
type panicCopy struct{}

func (panicCopy) AccessProfileOf(context.Context, string) (equipmentneed.AisleProfile, bool, error) {
	panic("the aisle access copy was read")
}

func (panicCopy) HandlingUnitOf(context.Context, string) (string, bool, error) {
	panic("the slot handling-unit copy was read")
}

func memoryLayout(t *testing.T) (layoutCopyWiring, *layoutcopy.MemoryStore) {
	t.Helper()
	store := layoutcopy.NewMemoryStore()
	_, err := store.ReplaceAisleAccess(context.Background(), ports.AisleAccessRecord{
		AisleId: "WH1-STOR-AMB-A07", SiteCode: "WH1", LevelAccess: map[string]string{"06": "LIFT_HIGH"}, DeclaredAt: time.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return layoutCopyWiring{aisles: store, slots: store}, store
}

// Legacy unchanged: with the policy off no deriver exists, whatever else the
// environment says, so the creation path reads no copy.
func TestBuildNeedsDeriver_OffBuildsNothing(t *testing.T) {
	for _, cfg := range []equipmentBootConfig{
		{mode: equipmentOff},
		{mode: equipmentOff, sites: []string{"WH1"}, layoutGroup: "g"},
		{},
	} {
		d, err := buildNeedsDeriver(cfg, layoutCopyWiring{aisles: panicCopy{}, slots: panicCopy{}}, quietLogger())
		if err != nil || d != nil {
			t.Fatalf("cfg %+v: deriver %v, err %v; want neither", cfg, d, err)
		}
	}
}

func TestBuildNeedsDeriver_ShadowAndOnCarryTheModeTheSitesAndTheCopy(t *testing.T) {
	wiring, store := memoryLayout(t)
	for mode, want := range map[equipmentMode]usecases.EquipmentMode{equipmentShadow: usecases.EquipmentShadow, equipmentOn: usecases.EquipmentOn} {
		d, err := buildNeedsDeriver(equipmentBootConfig{mode: mode, sites: []string{"WH1", "WH2"}}, wiring, quietLogger())
		if err != nil || d == nil {
			t.Fatalf("%s: deriver %v, err %v", mode, d, err)
		}
		if d.Policy.Mode != want || !slices.Equal(d.Policy.Sites, []string{"WH1", "WH2"}) {
			t.Errorf("%s: policy = %+v", mode, d.Policy)
		}
		if d.Aisles != ports.AisleAccessLookup(store) || d.Slots != ports.SlotHandlingUnitLookup(store) {
			t.Errorf("%s: the deriver does not read the wired layout copy", mode)
		}
		if d.Observer == nil {
			t.Errorf("%s: no observer: the shadow counters would go nowhere", mode)
		}
	}
}

func TestBuildNeedsDeriver_ActiveWithoutACopyIsABootError(t *testing.T) {
	for _, w := range []layoutCopyWiring{{}, {aisles: layoutcopy.NewMemoryStore()}, {slots: layoutcopy.NewMemoryStore()}} {
		_, err := buildNeedsDeriver(equipmentBootConfig{mode: equipmentOn}, w, quietLogger())
		if !errors.Is(err, errNoLayoutCopy) {
			t.Fatalf("err = %v, want errNoLayoutCopy", err)
		}
	}
}

// The creation path through the real wiring function run() calls.
func TestWireCreateTask_FollowsThePolicy(t *testing.T) {
	storage := storageAdapters{taskRepo: memory.NewTaskRepo(), processedEvents: memory.NewProcessedEventsRepo()}
	pub := events.NewBufferedPublisher()

	off, err := wireCreateTask(equipmentBootConfig{mode: equipmentOff}, storage, pub, nil, layoutCopyWiring{aisles: panicCopy{}, slots: panicCopy{}}, quietLogger())
	if err != nil || off.Needs != nil {
		t.Fatalf("off: Needs = %v, err %v; want nil", off.Needs, err)
	}
	// ...and an off creation really reads nothing.
	mv, _ := task.NewReplenishmentMove("r", "SKU", "WH1-STOR-AMB-A07-03-06-B", "WH1-STOR-AMB-A07-03-01-A", 1, "NORMAL")
	if _, err := off.ExecuteReplenishment(context.Background(), shared.NewCPT(time.Now().Add(time.Hour)), "o-1", shared.NewCapabilitySet("replenish"), mv); err != nil {
		t.Fatalf("off creation: %v", err)
	}

	wiring, _ := memoryLayout(t)
	for _, tc := range []struct {
		mode  equipmentMode
		sites []string
		want  []string
	}{
		{equipmentOn, nil, []string{"access:LIFT_HIGH", "replenish"}},
		{equipmentOn, []string{"WH1"}, []string{"access:LIFT_HIGH", "replenish"}},
		{equipmentOn, []string{"WH2"}, []string{"replenish"}},
		{equipmentShadow, nil, []string{"replenish"}},
	} {
		uc, err := wireCreateTask(equipmentBootConfig{mode: tc.mode, sites: tc.sites}, storage, pub, nil, wiring, quietLogger())
		if err != nil || uc.Needs == nil {
			t.Fatalf("%s %v: Needs = %v, err %v", tc.mode, tc.sites, uc.Needs, err)
		}
		got, err := uc.ExecuteReplenishment(context.Background(), shared.NewCPT(time.Now().Add(time.Hour)), "o-1", shared.NewCapabilitySet("replenish"), mv)
		if err != nil {
			t.Fatalf("%s %v: create: %v", tc.mode, tc.sites, err)
		}
		if names := got.RequiredCapabilityNames(); !slices.Equal(names, tc.want) {
			t.Errorf("%s %v: capabilities = %v, want %v", tc.mode, tc.sites, names, tc.want)
		}
	}

	if _, err := wireCreateTask(equipmentBootConfig{mode: equipmentOn}, storage, pub, nil, layoutCopyWiring{}, quietLogger()); !errors.Is(err, errNoLayoutCopy) {
		t.Fatalf("on without a copy: err = %v, want errNoLayoutCopy", err)
	}
}
