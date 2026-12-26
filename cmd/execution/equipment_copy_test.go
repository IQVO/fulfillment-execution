package main

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/system"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

func TestParseEquipmentConsumerGroup(t *testing.T) {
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
		{"shadow requires it", equipmentShadow, "", "", "EQUIPMENT_CONSUMER_GROUP is required"},
		{"on requires it", equipmentOn, "  ", "", "EQUIPMENT_CONSUMER_GROUP is required"},
		{"shadow trims it", equipmentShadow, " fulfillment-execution-equipment ", "fulfillment-execution-equipment", ""},
		{"on takes it", equipmentOn, "g", "g", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseEquipmentConsumerGroup(tc.mode, tc.raw)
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
// reported with the other problems.
func TestLoadBootConfig_EquipmentConsumerGroup(t *testing.T) {
	for _, mode := range []string{"shadow", "on"} {
		_, err := loadBootConfig(validEnv(map[string]string{"EQUIPMENT_REQUIREMENTS": mode, "FACILITY_LAYOUT_CONSUMER_GROUP": "g-layout"}))
		if err == nil || !strings.Contains(err.Error(), "EQUIPMENT_CONSUMER_GROUP is required") {
			t.Fatalf("%s without the group: err = %v, want it to name EQUIPMENT_CONSUMER_GROUP", mode, err)
		}
		cfg, err := loadBootConfig(validEnv(map[string]string{"EQUIPMENT_REQUIREMENTS": mode, "FACILITY_LAYOUT_CONSUMER_GROUP": "g-layout", "EQUIPMENT_CONSUMER_GROUP": "g-equip"}))
		if err != nil || cfg.equipment.equipmentGroup != "g-equip" || cfg.equipment.layoutGroup != "g-layout" {
			t.Fatalf("%s with both groups: cfg = %+v, err = %v", mode, cfg.equipment, err)
		}
	}
	if _, err := loadBootConfig(validEnv(nil)); err != nil {
		t.Fatalf("legacy environment (no equipment variable at all): %v", err)
	}
	_, err := loadBootConfig(validEnv(map[string]string{"EQUIPMENT_REQUIREMENTS": "shadow"}))
	if err == nil || !strings.Contains(err.Error(), "FACILITY_LAYOUT_CONSUMER_GROUP") || !strings.Contains(err.Error(), "EQUIPMENT_CONSUMER_GROUP") {
		t.Fatalf("err = %v, want both groups reported at once", err)
	}
}

// Legacy unchanged: with the policy off the equipment copy builds NOTHING.
// Not a consumer, not a store, not a grants adapter, and no database is
// needed (a storage without a pool is not an error: nothing is touched).
func TestBuildEquipmentCopy_OffBuildsNothing(t *testing.T) {
	for _, group := range []string{"", "g-ignored"} {
		w, err := buildEquipmentCopy(equipmentBootConfig{mode: equipmentOff, equipmentGroup: group}, storageAdapters{}, testRelease(), []string{"broker:9092"}, quietLogger())
		if err != nil {
			t.Fatalf("off must never fail: %v", err)
		}
		if w.enabled() || w.consumer != nil || w.grants != nil {
			t.Fatalf("off built %+v", w)
		}
		w.close() // safe on the zero value
	}
}

func TestBuildEquipmentCopy_ShadowAndOnBuildThePostgresCopyAndTheConsumer(t *testing.T) {
	for _, mode := range []equipmentMode{equipmentShadow, equipmentOn} {
		w, err := buildEquipmentCopy(equipmentBootConfig{mode: mode, equipmentGroup: "g-equip"}, lazyStorage(t), testRelease(), []string{"broker:9092"}, quietLogger())
		if err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		if !w.enabled() || w.consumer == nil {
			t.Fatalf("%s must build the consumer", mode)
		}
		if _, ok := w.grants.(*equipmentcopy.PostgresStore); !ok {
			t.Fatalf("%s: grants = %T, want *PostgresStore", mode, w.grants)
		}
		w.close()
	}
}

func TestBuildEquipmentCopy_WithoutPostgresIsABootErrorOnceEnabled(t *testing.T) {
	_, err := buildEquipmentCopy(equipmentBootConfig{mode: equipmentShadow, equipmentGroup: "g"}, storageAdapters{processedEvents: memory.NewProcessedEventsRepo()}, testRelease(), []string{"broker:9092"}, quietLogger())
	if !errors.Is(err, errNoDatabase) {
		t.Fatalf("err = %v, want errNoDatabase: there is no in-memory equipment copy at runtime", err)
	}
}

func TestStartEquipmentConsumer_DisabledHasNoLoopToWatch(t *testing.T) {
	if done := startEquipmentConsumer(equipmentCopyWiring{}, t.Context(), quietLogger()); done != nil {
		t.Fatal("a disabled consumer has no done channel: it must not be watched for death or awaited at shutdown")
	}
}

// panickingGrants fails the test, and the process, if anything reads it.
type panickingGrants struct{}

func (panickingGrants) GrantsFor(context.Context, shared.StationId, station.OccupantId, time.Time) (shared.CapabilitySet, error) {
	panic("the grants adapter was read with the equipment policy off")
}

// The one place the composition root builds the equipment rule of the claim
// paths. Off (the default) is the zero value, whatever adapter is around: no
// grants adapter reaches the use cases, so nothing is read and no answer
// changes. Shadow and on carry the policy, the sites, the copy and a counter.
func TestEquipmentClaims_OffIsTheZeroValueEvenWithAGrantsAdapterAround(t *testing.T) {
	w := equipmentCopyWiring{grants: panickingGrants{}}
	for _, cfg := range []equipmentBootConfig{{}, {mode: equipmentOff}, {mode: equipmentOff, sites: []string{"WH1"}, equipmentGroup: "g"}} {
		claims, err := w.claims(cfg, quietLogger())
		if err != nil {
			t.Fatalf("off must never fail: %v", err)
		}
		if claims.Grants != nil || claims.Observer != nil || claims.Policy.Mode != "" && claims.Policy.Mode != usecases.EquipmentOff || len(claims.Policy.Sites) != 0 {
			t.Fatalf("off built %+v, want the zero value", claims)
		}
	}
}

func TestEquipmentClaims_ShadowAndOnCarryThePolicyAndTheCopy(t *testing.T) {
	store := equipmentcopy.NewMemoryStore()
	for _, mode := range []equipmentMode{equipmentShadow, equipmentOn} {
		claims, err := equipmentCopyWiring{grants: store}.claims(equipmentBootConfig{mode: mode, sites: []string{"WH1", "WH2"}}, quietLogger())
		if err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		if claims.Policy.Mode != usecases.EquipmentMode(mode) || !reflect.DeepEqual(claims.Policy.Sites, []string{"WH1", "WH2"}) {
			t.Fatalf("%s: policy = %+v", mode, claims.Policy)
		}
		if claims.Grants != store {
			t.Fatalf("%s: grants = %v, want the wired copy", mode, claims.Grants)
		}
		if claims.Observer == nil {
			t.Fatalf("%s: no observer, refusals would go uncounted", mode)
		}
	}
}

func TestEquipmentClaims_ActivePolicyWithoutACopyIsAWiringError(t *testing.T) {
	for _, mode := range []equipmentMode{equipmentShadow, equipmentOn} {
		if _, err := (equipmentCopyWiring{}).claims(equipmentBootConfig{mode: mode}, quietLogger()); !errors.Is(err, errNoEquipmentCopy) {
			t.Fatalf("%s: err = %v, want errNoEquipmentCopy: matching with no grants would refuse every equipment task", mode, err)
		}
	}
}

// The rule reaches BOTH claim paths of the handlers the process serves.
func TestBuildHandlers_TheEquipmentRuleReachesBothClaimPaths(t *testing.T) {
	rig := newTransportRig(t, transportBootConfig{})
	w, err := buildTransport(rig.deps)
	if err != nil {
		t.Fatal(err)
	}
	store := equipmentcopy.NewMemoryStore()
	want := usecases.EquipmentClaims{Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn, Sites: []string{"WH1"}}, Grants: store}
	h := buildHandlers(rig.deps.storage, rig.deps.publisher, system.Clock{}, nil, nil, nil, nil,
		newCreateTask(rig.deps.storage, rig.deps.publisher, w.request), nil, quietLogger(), nil, w.request, want)
	if !reflect.DeepEqual(h.ClaimNext.Equipment, want) || !reflect.DeepEqual(h.FormWorkBatch.Equipment, want) {
		t.Fatalf("claim = %+v, batch = %+v, want %+v on both", h.ClaimNext.Equipment, h.FormWorkBatch.Equipment, want)
	}
	legacy := buildHandlers(rig.deps.storage, rig.deps.publisher, system.Clock{}, nil, nil, nil, nil,
		newCreateTask(rig.deps.storage, rig.deps.publisher, w.request), nil, quietLogger(), nil, w.request, usecases.EquipmentClaims{})
	if !reflect.DeepEqual(legacy.ClaimNext.Equipment, usecases.EquipmentClaims{}) || !reflect.DeepEqual(legacy.FormWorkBatch.Equipment, usecases.EquipmentClaims{}) {
		t.Fatalf("a zero rule must stay zero: claim = %+v, batch = %+v", legacy.ClaimNext.Equipment, legacy.FormWorkBatch.Equipment)
	}
}

// The real wiring (lookupSources, the function run() calls): off yields no
// equipment consumer and no grants adapter, shadow and on yield both.
func TestLookupSources_EquipmentCopyFollowsThePolicy(t *testing.T) {
	cfg, err := loadBootConfig(validEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	wired, closeAll, err := lookupSources(cfg, lazyStorage(t), testRelease(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	if wired.equipment.enabled() || wired.equipment.grants != nil {
		t.Fatalf("policy off built an equipment copy: %+v", wired.equipment)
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
	if !wired.equipment.enabled() || wired.equipment.grants == nil {
		t.Fatal("policy shadow must build the equipment consumer and the grants adapter")
	}
}

// The consumer joins the shutdown order and the death watch (ADR 0057) only
// when it exists; off, the plan is exactly the one without it.
func TestBackgroundPlan_EquipmentConsumerJoinsOnlyWhenEnabled(t *testing.T) {
	base := backgroundLoops{
		stopRelay: func() {}, cancelConsumer: func() {}, relayDone: closedChan(), workReleased: closedChan(), catalogue: closedChan(),
		lookups: lookupConsumers{classification: closedChan(), interleaving: closedChan(), packView: closedChan()},
	}
	_, offLoops := base.plan()
	for _, l := range offLoops {
		if strings.Contains(l.name, "equipment") {
			t.Fatalf("policy off must not watch %q", l.name)
		}
	}
	offStages, _ := base.plan()
	<-offStages[0].done // a nil equipment channel must not hang the consumers stage

	on := base
	equipmentDone := make(chan struct{})
	on.lookups.equipment = equipmentDone
	onStages, onLoops := on.plan()
	watched := false
	for _, l := range onLoops {
		watched = watched || l.name == "equipment consumer"
	}
	if !watched {
		t.Fatal("an enabled equipment consumer must be watched for death")
	}
	select {
	case <-onStages[0].done:
		t.Fatal("the consumers stage must wait for the equipment consumer")
	case <-time.After(50 * time.Millisecond):
	}
	close(equipmentDone)
	select {
	case <-onStages[0].done:
	case <-time.After(2 * time.Second):
		t.Fatal("the consumers stage did not finish once the equipment consumer stopped")
	}
	if !reflect.DeepEqual(planNames(offStages), planNames(onStages)) {
		t.Fatalf("stage order changed: %v vs %v", planNames(offStages), planNames(onStages))
	}
}

// testRelease is what run() hands the equipment wiring for the lease release:
// the publisher and the clock it built earlier.
func testRelease() releaseDeps {
	return releaseDeps{publisher: events.NewBufferedPublisher(), clock: memory.NewFixedClock(time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC))}
}

// The lease release is part of the equipment apply (ADR 0076): off builds none
// (the consumer does not even exist); shadow and on build it over the same
// store the grants come from, the storage repositories, the publisher and clock
// run() built, the policy and a counter.
func TestBuildEquipmentCopy_TheApplyCarriesTheLeaseReleaseOnlyWhenEnabled(t *testing.T) {
	off, err := buildEquipmentCopy(equipmentBootConfig{mode: equipmentOff}, storageAdapters{}, testRelease(), []string{"broker:9092"}, quietLogger())
	if err != nil || off.apply != nil {
		t.Fatalf("off: apply = %v, err = %v; want nothing built", off.apply, err)
	}
	for _, mode := range []equipmentMode{equipmentShadow, equipmentOn} {
		checkLeaseReleaseWiring(t, mode)
	}
}

func checkLeaseReleaseWiring(t *testing.T, mode equipmentMode) {
	t.Helper()
	rel := testRelease()
	storage := lazyStorage(t)
	storage.taskRepo, storage.stationRepo, storage.workBatchRepo = memory.NewTaskRepo(), memory.NewStationRepo(), memory.NewWorkBatchRepo()
	w, err := buildEquipmentCopy(equipmentBootConfig{mode: mode, equipmentGroup: "g", sites: []string{"WH1"}}, storage, rel, []string{"broker:9092"}, quietLogger())
	if err != nil {
		t.Fatalf("%s: %v", mode, err)
	}
	defer w.close()
	r := w.apply.Release
	if r == nil {
		t.Fatalf("%s: the apply has no lease release", mode)
	}
	if r.Policy.Mode != usecases.EquipmentMode(mode) || !reflect.DeepEqual(r.Policy.Sites, []string{"WH1"}) {
		t.Errorf("%s: policy = %+v", mode, r.Policy)
	}
	if r.Tasks != storage.taskRepo || r.Stations != storage.stationRepo || r.Batches != storage.workBatchRepo {
		t.Errorf("%s: the release must use the storage repositories", mode)
	}
	if r.Publisher != rel.publisher || r.Clock != rel.clock {
		t.Errorf("%s: the release must publish through the publisher and the clock run() built", mode)
	}
	if any(r.Sessions) != any(w.grants) || any(r.Grants) != any(w.grants) {
		t.Errorf("%s: the release must read the same copy the claim reads", mode)
	}
	if r.Observer == nil {
		t.Errorf("%s: no observer, releases would go uncounted", mode)
	}
}
