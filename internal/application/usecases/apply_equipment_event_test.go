package usecases_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

var equipT0 = time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)

const (
	eqUnit    = "unit-rt01"
	eqStation = shared.StationId("S-12")
	eqWho     = station.OccupantId("A-100")
)

var eqCaps = shared.NewCapabilitySet("access:LIFT_HIGH", "equip:reach-truck", "hu:pallet")

func eqStatus(version int64, status string, minute int) ports.EquipmentUnitStatus {
	return ports.EquipmentUnitStatus{UnitId: eqUnit, Site: "WH1", Status: status, Version: version, At: equipT0.Add(time.Duration(minute) * time.Minute)}
}

func signedOn(eventId, session string, version int64, minute int) usecases.EquipmentRequest {
	at := equipT0.Add(time.Duration(minute) * time.Minute)
	return usecases.EquipmentRequest{EventId: eventId, Change: usecases.EquipmentSessionStarted,
		Unit: eqStatus(version, "IN_USE", minute),
		Start: ports.EquipmentSessionStart{SessionId: session, UnitId: eqUnit, StationId: string(eqStation), AssociateId: string(eqWho),
			Capabilities: eqCaps, StartedAt: at}}
}

func signedOff(eventId, session string, version int64, minute int, status string) usecases.EquipmentRequest {
	at := equipT0.Add(time.Duration(minute) * time.Minute)
	return usecases.EquipmentRequest{EventId: eventId, Change: usecases.EquipmentSessionEnded,
		Unit: eqStatus(version, status, minute),
		End:  ports.EquipmentSessionEnd{SessionId: session, UnitId: eqUnit, StationId: string(eqStation), AssociateId: string(eqWho), EndedAt: at}}
}

func availability(eventId string, version int64, status string, minute int) usecases.EquipmentRequest {
	return usecases.EquipmentRequest{EventId: eventId, Change: usecases.EquipmentUnitStatusChanged, Unit: eqStatus(version, status, minute)}
}

func holdsAt(t tb, s *equipmentcopy.MemoryStore, minute int) shared.CapabilitySet {
	t.Helper()
	got, err := s.GrantsFor(context.Background(), eqStation, eqWho, equipT0.Add(time.Duration(minute)*time.Minute))
	if err != nil {
		t.Fatalf("grants: %v", err)
	}
	return got
}

func applyAll(t tb, uc *usecases.ApplyEquipmentEvent, events []usecases.EquipmentRequest) {
	t.Helper()
	for _, ev := range events {
		if err := uc.Execute(context.Background(), ev); err != nil {
			t.Fatalf("apply %s: %v", ev.EventId, err)
		}
	}
}

func newEquipmentUC() (*usecases.ApplyEquipmentEvent, *equipmentcopy.MemoryStore) {
	store := equipmentcopy.NewMemoryStore()
	return &usecases.ApplyEquipmentEvent{Processed: memory.NewProcessedEventsRepo(), Copy: store}, store
}

func TestApplyEquipmentEvent_SignOnGrantsAndSignOffEnds(t *testing.T) {
	ctx := context.Background()
	uc, store := newEquipmentUC()
	must1(t, uc.Execute(ctx, signedOn("on-1", "s1", 3, 1)))
	must1(t, uc.Execute(ctx, availability("av-1", 3, "IN_USE", 1)))
	if got := holdsAt(t, store, 2); len(got) != 3 {
		t.Fatalf("after the sign-on the occupant holds %v, want the 3 capabilities", got)
	}
	if st, v, ok, _ := store.UnitStatusOf(ctx, eqUnit); !ok || st != "IN_USE" || v != 3 {
		t.Fatalf("unit = %q v%d ok=%v; the sign-on carries the unit status", st, v, ok)
	}
	must1(t, uc.Execute(ctx, signedOff("off-1", "s1", 4, 10, "AVAILABLE")))
	must1(t, uc.Execute(ctx, availability("av-2", 4, "AVAILABLE", 10)))
	if got := holdsAt(t, store, 11); len(got) != 0 {
		t.Fatalf("after the sign-off the occupant holds %v, want nothing", got)
	}
	if got := holdsAt(t, store, 5); len(got) != 3 {
		t.Fatalf("inside the session window the occupant holds %v, want the 3 capabilities", got)
	}
}

func TestApplyEquipmentEvent_UnitOutOfServiceGrantsNothing(t *testing.T) {
	ctx := context.Background()
	uc, store := newEquipmentUC()
	must1(t, uc.Execute(ctx, signedOn("on-1", "s1", 3, 1)))
	must1(t, uc.Execute(ctx, availability("av-oos", 5, "OUT_OF_SERVICE", 4)))
	if got := holdsAt(t, store, 5); len(got) != 0 {
		t.Fatalf("an out of service unit grants %v, want nothing", got)
	}
}

// The events of one command share their version: applying them one after the
// other, in either order, is the same state (an equal version is a
// duplicate-safe fact).
func TestApplyEquipmentEvent_EventsOfOneCommandInEitherOrder(t *testing.T) {
	ctx := context.Background()
	for name, order := range map[string][]usecases.EquipmentRequest{
		"signOnThenAvailability": {signedOn("on", "s1", 3, 1), availability("av", 3, "IN_USE", 1)},
		"availabilityThenSignOn": {availability("av", 3, "IN_USE", 1), signedOn("on", "s1", 3, 1)},
	} {
		t.Run(name, func(t *testing.T) {
			uc, store := newEquipmentUC()
			for _, r := range order {
				must1(t, uc.Execute(ctx, r))
			}
			if got := holdsAt(t, store, 2); len(got) != 3 {
				t.Fatalf("holds %v, want the 3 capabilities", got)
			}
		})
	}
}

// A person signing on to the same unit tomorrow is a NEW session id: it is a
// new session, not absorbed as a replay of the first.
func TestApplyEquipmentEvent_TheSamePersonOnTheSameUnitTomorrowIsANewSession(t *testing.T) {
	ctx := context.Background()
	uc, store := newEquipmentUC()
	must1(t, uc.Execute(ctx, signedOn("on-1", "s1", 3, 1)))
	must1(t, uc.Execute(ctx, signedOff("off-1", "s1", 4, 10, "AVAILABLE")))
	must1(t, uc.Execute(ctx, signedOn("on-2", "s2", 5, 24*60)))
	if got := holdsAt(t, store, 24*60+1); len(got) != 3 {
		t.Fatalf("tomorrow's sign-on holds %v, want the 3 capabilities", got)
	}
	if got := holdsAt(t, store, 60); len(got) != 0 {
		t.Fatalf("between the sessions the occupant holds %v, want nothing", got)
	}
}

// A parked event re-armed after newer events of its unit never undoes them.
func TestApplyEquipmentEvent_AnOldStatusNeverUndoesANewerOne(t *testing.T) {
	ctx := context.Background()
	uc, store := newEquipmentUC()
	must1(t, uc.Execute(ctx, signedOn("on-1", "s1", 3, 1)))
	must1(t, uc.Execute(ctx, availability("av-oos", 6, "OUT_OF_SERVICE", 4)))
	must1(t, uc.Execute(ctx, availability("av-old", 3, "IN_USE", 1)))
	if st, v, _, _ := store.UnitStatusOf(ctx, eqUnit); st != "OUT_OF_SERVICE" || v != 6 {
		t.Fatalf("unit = %q v%d; a stale event changed the copy", st, v)
	}
	if got := holdsAt(t, store, 5); len(got) != 0 {
		t.Fatalf("holds %v after a stale IN_USE, want nothing", got)
	}
}

// A sign-off applied before its sign-on (a re-armed parked event) leaves the
// session ended.
func TestApplyEquipmentEvent_ASignOffBeforeItsSignOnLeavesTheSessionEnded(t *testing.T) {
	ctx := context.Background()
	uc, store := newEquipmentUC()
	must1(t, uc.Execute(ctx, signedOff("off-1", "s1", 4, 10, "AVAILABLE")))
	must1(t, uc.Execute(ctx, signedOn("on-1", "s1", 3, 1)))
	if got := holdsAt(t, store, 11); len(got) != 0 {
		t.Fatalf("holds %v after the late sign-on, want nothing (the session ended)", got)
	}
}

// At-least-once delivery: a redelivery of the same CloudEvents id has exactly
// one effect, for every kind.
func TestApplyEquipmentEvent_DuplicateCloudEventIdHasOneEffect(t *testing.T) {
	ctx := context.Background()
	for name, req := range map[string]usecases.EquipmentRequest{
		"signOn": signedOn("dup-on", "s1", 3, 1), "signOff": signedOff("dup-off", "s1", 4, 10, "AVAILABLE"), "availability": availability("dup-av", 3, "IN_USE", 1),
	} {
		t.Run(name, func(t *testing.T) {
			spy := &countingEquipmentCopy{EquipmentCopy: equipmentcopy.NewMemoryStore()}
			uc := &usecases.ApplyEquipmentEvent{Processed: memory.NewProcessedEventsRepo(), Copy: spy}
			for i := 0; i < 3; i++ {
				must1(t, uc.Execute(ctx, req))
			}
			want := 1
			if req.Change != usecases.EquipmentUnitStatusChanged {
				want = 2
			}
			if spy.calls != want {
				t.Fatalf("the copy was written %d times, want %d (dedupe on the CloudEvents id)", spy.calls, want)
			}
		})
	}
}

type countingEquipmentCopy struct {
	ports.EquipmentCopy
	calls int
}

func (c *countingEquipmentCopy) StartSession(ctx context.Context, r ports.EquipmentSessionStart) (bool, error) {
	c.calls++
	return c.EquipmentCopy.StartSession(ctx, r)
}

func (c *countingEquipmentCopy) EndSession(ctx context.Context, r ports.EquipmentSessionEnd) (bool, error) {
	c.calls++
	return c.EquipmentCopy.EndSession(ctx, r)
}

func (c *countingEquipmentCopy) RecordUnitStatus(ctx context.Context, r ports.EquipmentUnitStatus) (bool, error) {
	c.calls++
	return c.EquipmentCopy.RecordUnitStatus(ctx, r)
}

// failingEquipmentCopy fails every write with errFake and counts the calls.
type failingEquipmentCopy struct{ calls int }

func (f *failingEquipmentCopy) StartSession(context.Context, ports.EquipmentSessionStart) (bool, error) {
	f.calls++
	return false, errFake
}

func (f *failingEquipmentCopy) EndSession(context.Context, ports.EquipmentSessionEnd) (bool, error) {
	f.calls++
	return false, errFake
}

func (f *failingEquipmentCopy) RecordUnitStatus(context.Context, ports.EquipmentUnitStatus) (bool, error) {
	f.calls++
	return false, errFake
}

// Without a UnitOfWork a failed write undoes the processed-event claim, so the
// retry of the same event applies instead of being lost.
func TestApplyEquipmentEvent_FailedWriteReleasesTheClaim(t *testing.T) {
	ctx := context.Background()
	for name, req := range map[string]usecases.EquipmentRequest{
		"signOn": signedOn("f-on", "s1", 3, 1), "signOff": signedOff("f-off", "s1", 4, 10, "AVAILABLE"), "availability": availability("f-av", 3, "IN_USE", 1),
	} {
		t.Run(name, func(t *testing.T) {
			processed := memory.NewProcessedEventsRepo()
			uc := &usecases.ApplyEquipmentEvent{Processed: processed, Copy: &failingEquipmentCopy{}}
			if err := uc.Execute(ctx, req); !errors.Is(err, errFake) {
				t.Fatalf("err = %v, want the write failure", err)
			}
			if isNew, _ := processed.MarkProcessed(ctx, req.EventId); !isNew {
				t.Fatal("the failed apply must release the processed-event claim (no UnitOfWork)")
			}
		})
	}
}

func TestApplyEquipmentEvent_ProcessedStoreFailureSurfacesAndWritesNothing(t *testing.T) {
	spy := &failingEquipmentCopy{}
	uc := &usecases.ApplyEquipmentEvent{Processed: failingProcessed{err: errFake}, Copy: spy}
	if err := uc.Execute(context.Background(), signedOn("p", "s1", 3, 1)); !errors.Is(err, errFake) {
		t.Fatalf("err = %v, want the mark failure", err)
	}
	if spy.calls != 0 {
		t.Fatalf("the copy was written %d times after a failed claim", spy.calls)
	}
}

func TestApplyEquipmentEvent_RunsInsideTheUnitOfWork(t *testing.T) {
	uow := &recordingUoW{}
	uc := &usecases.ApplyEquipmentEvent{Processed: memory.NewProcessedEventsRepo(), Copy: equipmentcopy.NewMemoryStore(), UnitOfWork: uow}
	must1(t, uc.Execute(context.Background(), signedOn("u", "s1", 3, 1)))
	if uow.calls != 1 {
		t.Fatalf("UnitOfWork.Execute called %d times, want 1 (the claim, the session and the status commit together)", uow.calls)
	}
}

func TestApplyEquipmentEvent_UnknownChangeIsRefused(t *testing.T) {
	uc, _ := newEquipmentUC()
	if err := uc.Execute(context.Background(), usecases.EquipmentRequest{EventId: "x", Change: usecases.EquipmentChange(99)}); err == nil {
		t.Fatal("an unknown change kind must be refused, not silently marked processed")
	}
}

// Property: for one unit whose commands alternate sign-on and sign-off (each
// command's events share a version), the copy ends in the same state whatever
// order the events arrive in (a re-armed parked event included).
func TestPropApplyEquipmentEvent_AnyDeliveryOrderEndsInTheSameState(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 6).Draw(t, "commands")
		var events []usecases.EquipmentRequest
		for i := 0; i < n; i++ {
			session, version, minute := fmt.Sprintf("s%d", i), int64(i+2), 10*i+1
			if i%2 == 0 {
				events = append(events, signedOn(fmt.Sprintf("on-%d", i), session, version, minute), availability(fmt.Sprintf("avon-%d", i), version, "IN_USE", minute))
				continue
			}
			prev := fmt.Sprintf("s%d", i-1)
			events = append(events, signedOff(fmt.Sprintf("off-%d", i), prev, version, minute, "AVAILABLE"), availability(fmt.Sprintf("avoff-%d", i), version, "AVAILABLE", minute))
		}
		ctx := context.Background()
		inOrder, inOrderStore := newEquipmentUC()
		applyAll(t, inOrder, events)
		shuffled, shuffledStore := newEquipmentUC()
		applyAll(t, shuffled, rapid.Permutation(events).Draw(t, "order"))
		for minute := 0; minute < 10*n+5; minute += 3 {
			a, b := holdsAt(t, inOrderStore, minute), holdsAt(t, shuffledStore, minute)
			if len(a) != len(b) {
				t.Fatalf("at +%dm the in-order copy holds %v and the shuffled one %v", minute, a, b)
			}
		}
		s1, v1, _, _ := inOrderStore.UnitStatusOf(ctx, eqUnit)
		s2, v2, _, _ := shuffledStore.UnitStatusOf(ctx, eqUnit)
		if s1 != s2 || v1 != v2 {
			t.Fatalf("unit status %q v%d in order, %q v%d shuffled", s1, v1, s2, v2)
		}
	})
}
