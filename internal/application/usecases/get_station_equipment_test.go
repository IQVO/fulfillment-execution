package usecases_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// seFixture is the station equipment read (ADR 0078) over an in-memory copy,
// next to the ClaimNext that reads the very same copy.
type seFixture struct {
	h     *harness
	store *equipmentcopy.MemoryStore
	read  *usecases.GetStationEquipment
	claim *usecases.ClaimNext
	ctx   context.Context
}

func newSEFixture(mode usecases.EquipmentMode) *seFixture {
	h := newHarness()
	store := equipmentcopy.NewMemoryStore()
	eq := usecases.EquipmentClaims{Policy: usecases.EquipmentPolicy{Mode: mode}, Grants: store, Sessions: store}
	return &seFixture{
		h: h, store: store, ctx: context.Background(),
		read: &usecases.GetStationEquipment{Stations: h.stations, Equipment: eq, Clock: h.clock},
		claim: &usecases.ClaimNext{Tasks: h.tasks, Stations: h.stations, Publisher: h.publisher, Clock: h.clock,
			Equipment: eq},
	}
}

func (f *seFixture) station(t tb, occupant string, caps ...shared.Capability) {
	t.Helper()
	st := station.New("s1", shared.NewCapabilitySet(caps...))
	if occupant != "" {
		if err := st.CheckIn(station.OccupantId(occupant)); err != nil {
			t.Fatalf("check in: %v", err)
		}
	}
	if err := f.h.stations.Save(f.ctx, st); err != nil {
		t.Fatalf("save station: %v", err)
	}
}

func (f *seFixture) signOn(t tb, session, unit, who string, minutesAgo int, caps ...shared.Capability) {
	t.Helper()
	_, err := f.store.StartSession(f.ctx, ports.EquipmentSessionStart{
		SessionId: session, UnitId: unit, StationId: "s1", AssociateId: who,
		Capabilities: shared.NewCapabilitySet(caps...), StartedAt: epoch.Add(-time.Duration(minutesAgo) * time.Minute),
	})
	if err != nil {
		t.Fatalf("sign on: %v", err)
	}
}

func (f *seFixture) unitStatus(t tb, unit, status string, version int64) {
	t.Helper()
	if _, err := f.store.RecordUnitStatus(f.ctx, ports.EquipmentUnitStatus{UnitId: unit, Site: "WH1", Status: status, Version: version, At: epoch}); err != nil {
		t.Fatalf("status: %v", err)
	}
}

func (f *seFixture) get(t tb) *usecases.StationEquipment {
	t.Helper()
	got, err := f.read.Execute(f.ctx, "s1")
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return got
}

func TestGetStationEquipment_UnknownStationIsNotFound(t *testing.T) {
	f := newSEFixture(usecases.EquipmentOn)
	if _, err := f.read.Execute(f.ctx, "nope"); !errors.Is(err, usecases.ErrStationNotFound) {
		t.Fatalf("err = %v, want ErrStationNotFound", err)
	}
}

// panicSessions and poison are reads that must never happen.
type panicSessions struct{}

func (panicSessions) ActiveSessionsOf(context.Context, shared.StationId, station.OccupantId, time.Time) ([]ports.EquipmentActiveSession, error) {
	panic("equipment sessions were read although the policy is off")
}

// Policy off is the default: 200-shaped answer with empty lists, and the copy
// is never read, for the explicit mode, the empty mode and a zero value.
func TestGetStationEquipment_OffAnswersEmptyAndReadsNothingFromTheCopy(t *testing.T) {
	for _, mode := range []usecases.EquipmentMode{"", usecases.EquipmentOff} {
		t.Run("mode "+string(mode), func(t *testing.T) {
			f := newSEFixture(mode)
			f.read.Equipment.Grants = poison{t}
			f.read.Equipment.Sessions = panicSessions{}
			f.station(t, "worker-1", "pick", lift) // even a literal equipment capability is not shown
			got := f.get(t)
			if got.Policy != usecases.EquipmentOff || got.StationId != "s1" || got.OccupantId != "worker-1" {
				t.Fatalf("answer = %+v", got)
			}
			if got.Registered == nil || got.Granted == nil || got.Effective == nil ||
				len(got.Registered)+len(got.Granted)+len(got.Effective) != 0 {
				t.Fatalf("lists must be empty and non-nil: %+v", got)
			}
		})
	}
	h := newHarness()
	zero := &usecases.GetStationEquipment{Stations: h.stations, Clock: h.clock}
	_ = h.stations.Save(context.Background(), station.New("s1", shared.NewCapabilitySet("pick")))
	if got, err := zero.Execute(context.Background(), "s1"); err != nil || got.Policy != usecases.EquipmentOff {
		t.Fatalf("zero value = %+v, %v", got, err)
	}
}

func TestGetStationEquipment_ASignedOnOccupantSeesTheirUnitsAndGrants(t *testing.T) {
	f := newSEFixture(usecases.EquipmentOn)
	f.station(t, "worker-1", "pick", "equip:scanner")
	f.signOn(t, "sess-b", "RT-02", "worker-1", 5, pallet)
	f.signOn(t, "sess-a", "RT-01", "worker-1", 10, lift, reachTr)
	got := f.get(t)
	if got.Policy != usecases.EquipmentOn || got.OccupantId != "worker-1" {
		t.Fatalf("answer = %+v", got)
	}
	wantReg := []usecases.StationEquipmentSession{
		{SessionId: "sess-a", UnitId: "RT-01", StartedAt: epoch.Add(-10 * time.Minute)},
		{SessionId: "sess-b", UnitId: "RT-02", StartedAt: epoch.Add(-5 * time.Minute)},
	}
	if !reflect.DeepEqual(got.Registered, wantReg) {
		t.Fatalf("registered = %+v, want %+v", got.Registered, wantReg)
	}
	wantGrants := []usecases.StationEquipmentGrant{
		{SessionId: "sess-a", UnitId: "RT-01", Capabilities: []string{"access:LIFT_HIGH", "equip:reach-truck"}},
		{SessionId: "sess-b", UnitId: "RT-02", Capabilities: []string{"hu:pallet"}},
	}
	if !reflect.DeepEqual(got.Granted, wantGrants) {
		t.Fatalf("granted = %+v, want %+v", got.Granted, wantGrants)
	}
	// Sorted, equipment namespaces only: the registered "pick" is not shown, the registered
	// "equip:scanner" is.
	want := []string{"access:LIFT_HIGH", "equip:reach-truck", "equip:scanner", "hu:pallet"}
	if !reflect.DeepEqual(got.Effective, want) {
		t.Fatalf("effective = %v, want %v", got.Effective, want)
	}
}

// A session left open by one person grants nothing to the next person who
// checks in at the same station.
func TestGetStationEquipment_AnotherOccupantOfTheSameStationSeesNone(t *testing.T) {
	f := newSEFixture(usecases.EquipmentOn)
	f.station(t, "worker-2", "pick")
	f.signOn(t, "sess-a", "RT-01", "worker-1", 10, lift)
	got := f.get(t)
	if got.OccupantId != "worker-2" || len(got.Registered) != 0 || len(got.Granted) != 0 || len(got.Effective) != 0 {
		t.Fatalf("answer = %+v, want worker-2 with nothing", got)
	}
}

func TestGetStationEquipment_NobodyCheckedInOmitsTheOccupantAndListsNoSession(t *testing.T) {
	f := newSEFixture(usecases.EquipmentOn)
	f.station(t, "", "pick", lift)
	f.signOn(t, "sess-a", "RT-01", "worker-1", 10, pallet)
	got := f.get(t)
	if got.OccupantId != "" || len(got.Registered) != 0 || len(got.Granted) != 0 {
		t.Fatalf("answer = %+v", got)
	}
	if !reflect.DeepEqual(got.Effective, []string{string(lift)}) {
		t.Fatalf("effective = %v, want the station's registered equipment capability only", got.Effective)
	}
}

func TestGetStationEquipment_AUnitOutOfServiceIsRegisteredButNotGranted(t *testing.T) {
	f := newSEFixture(usecases.EquipmentOn)
	f.station(t, "worker-1", "pick")
	f.signOn(t, "sess-a", "RT-01", "worker-1", 10, lift)
	f.signOn(t, "sess-b", "RT-02", "worker-1", 5, pallet)
	f.unitStatus(t, "RT-01", "OUT_OF_SERVICE", 2)
	got := f.get(t)
	if len(got.Registered) != 2 {
		t.Fatalf("registered = %+v, want both units", got.Registered)
	}
	if len(got.Granted) != 1 || got.Granted[0].SessionId != "sess-b" {
		t.Fatalf("granted = %+v, want only sess-b", got.Granted)
	}
	if !reflect.DeepEqual(got.Effective, []string{string(pallet)}) {
		t.Fatalf("effective = %v", got.Effective)
	}
	f.unitStatus(t, "RT-01", "IN_USE", 3)
	if got := f.get(t); len(got.Granted) != 2 || len(got.Effective) != 2 {
		t.Fatalf("a usable status must restore the grant: %+v", got)
	}
}

func TestGetStationEquipment_ASignedOffSessionIsGone(t *testing.T) {
	f := newSEFixture(usecases.EquipmentOn)
	f.station(t, "worker-1", "pick")
	f.signOn(t, "sess-a", "RT-01", "worker-1", 10, lift)
	if _, err := f.store.EndSession(f.ctx, ports.EquipmentSessionEnd{SessionId: "sess-a", UnitId: "RT-01", StationId: "s1", AssociateId: "worker-1", EndedAt: epoch.Add(-time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if got := f.get(t); len(got.Registered) != 0 || len(got.Effective) != 0 {
		t.Fatalf("answer = %+v", got)
	}
}

// Shadow: the claim matches the registered capabilities only; the read shows
// what on would use.
func TestGetStationEquipment_ShadowPreviewsWhatOnWouldUse(t *testing.T) {
	f := newSEFixture(usecases.EquipmentShadow)
	f.station(t, "worker-1", "pick")
	f.signOn(t, "sess-a", "RT-01", "worker-1", 10, lift)
	got := f.get(t)
	if got.Policy != usecases.EquipmentShadow || !reflect.DeepEqual(got.Effective, []string{string(lift)}) || len(got.Granted) != 1 {
		t.Fatalf("answer = %+v", got)
	}
}

// A copy that cannot be read is an error, never a smaller answer.
func TestGetStationEquipment_AnUnreadableCopyIsAnErrorNotASmallerAnswer(t *testing.T) {
	boom := errors.New("copy down")
	t.Run("grants", func(t *testing.T) {
		f := newSEFixture(usecases.EquipmentOn)
		g := memoryGrantsFailing(boom)
		f.read.Equipment.Grants = g
		f.station(t, "worker-1", "pick")
		if _, err := f.read.Execute(f.ctx, "s1"); err == nil {
			t.Fatal("a failed grants read must fail the read")
		}
	})
	t.Run("sessions", func(t *testing.T) {
		f := newSEFixture(usecases.EquipmentOn)
		f.read.Equipment.Sessions = failingSessions{boom}
		f.station(t, "worker-1", "pick")
		if _, err := f.read.Execute(f.ctx, "s1"); !errors.Is(err, boom) {
			t.Fatalf("err = %v, want the copy's error", err)
		}
	})
}

type failingSessions struct{ err error }

func (f failingSessions) ActiveSessionsOf(context.Context, shared.StationId, station.OccupantId, time.Time) ([]ports.EquipmentActiveSession, error) {
	return nil, f.err
}

type failingGrants struct{ err error }

func (f failingGrants) GrantsFor(context.Context, shared.StationId, station.OccupantId, time.Time) (shared.CapabilitySet, error) {
	return nil, f.err
}

func memoryGrantsFailing(err error) ports.EquipmentGrants { return failingGrants{err} }

// What the read reports as effective is what ClaimNext matches against, by the
// same function: for every equipment capability, a PICK that needs exactly it
// is claimable at the station if and only if the read lists it. Random
// registered sets, sign-ons, unit statuses and sign-offs.
func TestPropGetStationEquipment_EffectiveIsExactlyWhatClaimNextUses(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		f := newSEFixture(usecases.EquipmentOn)
		f.station(t, "worker-1", append([]shared.Capability{"pick"}, drawCaps(t, "registered")...)...)
		statuses := []string{"AVAILABLE", "IN_USE", "OUT_OF_SERVICE", "AWAITING_INSPECTION", "CHARGING"}
		n := rapid.IntRange(0, 4).Draw(t, "sessions")
		for i := 0; i < n; i++ {
			unit := "U-" + string(rune('A'+i))
			who := rapid.SampledFrom([]string{"worker-1", "worker-2"}).Draw(t, "who")
			f.signOn(t, "sess-"+unit, unit, who, 10+i, drawCaps(t, "grant")...)
			if rapid.Bool().Draw(t, "has status") {
				f.unitStatus(t, unit, rapid.SampledFrom(statuses).Draw(t, "status"), 2)
			}
			if rapid.Bool().Draw(t, "signed off") {
				_, _ = f.store.EndSession(f.ctx, ports.EquipmentSessionEnd{SessionId: "sess-" + unit, UnitId: unit, StationId: "s1", AssociateId: who, EndedAt: epoch.Add(-time.Minute)})
			}
		}
		read := map[shared.Capability]bool{}
		for _, c := range f.get(t).Effective {
			read[shared.Capability(c)] = true
		}
		for _, c := range equipVocabulary {
			if !c.IsEquipmentNeed() {
				continue
			}
			ff := &equipFixture{h: f.h, ctx: f.ctx}
			id := "need-" + string(c)
			ff.pick(t, id, "WH1", 1, "pick", c)
			_, err := f.claim.Execute(f.ctx, "s1", task.Pick)
			claimable := err == nil // a claimed task leaves the pool; one that was refused never becomes claimable
			if claimable != read[c] {
				t.Fatalf("%s: ClaimNext claimable=%v (err %v) but the read lists it=%v", c, claimable, err, read[c])
			}
		}
	})
}
