package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// applyWithRelease wires ApplyEquipmentEvent over the fixture's own copy, so the
// release reads what the apply just wrote.
func applyWithRelease(f *rlFixture) *usecases.ApplyEquipmentEvent {
	return &usecases.ApplyEquipmentEvent{Processed: memory.NewProcessedEventsRepo(), Copy: f.store, Release: f.uc}
}

// fixture clock is the epoch; the equipment helpers of apply_equipment_event_test
// stamp their events from equipT0, which the fixture's sessions must precede.
func rlSignedOn(f *rlFixture) {
	f.station(eqStation, string(eqWho), "pick")
	f.leased("t1", eqStation, "access:LIFT_HIGH")
}

func rlApply(t *testing.T, uc *usecases.ApplyEquipmentEvent, evs ...usecases.EquipmentRequest) {
	t.Helper()
	for _, ev := range evs {
		if err := uc.Execute(context.Background(), ev); err != nil {
			t.Fatalf("apply %s: %v", ev.EventId, err)
		}
	}
}

func TestApplyEquipmentEvent_ASignOffReleasesInTheSameApply(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.clock.Set(equipT0.Add(30 * time.Minute))
	uc := applyWithRelease(f)
	rlSignedOn(f)
	rlApply(t, uc, signedOn("on-1", "s1", 2, 1))

	rlApply(t, uc, signedOff("off-1", "s1", 3, 10, "AVAILABLE"))
	f.wantReleased(t, "t1")
	f.wantNames(t, "TaskLeaseReleased", "TaskAvailable")
	if r := f.released(); r[0].Reason != shared.LeaseReleaseEquipmentSignedOff {
		t.Fatalf("reason = %s", r[0].Reason)
	}
}

func TestApplyEquipmentEvent_AUnitOutOfServiceReleasesInTheSameApply(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.clock.Set(equipT0.Add(30 * time.Minute))
	uc := applyWithRelease(f)
	rlSignedOn(f)
	rlApply(t, uc, signedOn("on-1", "s1", 2, 1))

	rlApply(t, uc, availability("av-1", 3, "OUT_OF_SERVICE", 10))
	f.wantReleased(t, "t1")
	if r := f.released(); len(r) != 1 || r[0].Reason != shared.LeaseReleaseEquipmentUnavailable {
		t.Fatalf("events = %+v", r)
	}
}

// What triggers nothing: a usable status, a stale status the version guard
// ignores, a duplicate sign-off whose session already ended, a redelivered id.
func TestApplyEquipmentEvent_OnlyARealChangeTriggersARelease(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.clock.Set(equipT0.Add(30 * time.Minute))
	f.uc.Sessions = failSessions{f.store} // any read of sessions would fail the apply
	uc := applyWithRelease(f)
	rlSignedOn(f)
	rlApply(t, uc, signedOn("on-1", "s1", 5, 1)) // a sign-on with a usable status
	rlApply(t, uc, availability("av-ok", 6, "AVAILABLE", 2))
	rlApply(t, uc, availability("av-stale", 4, "OUT_OF_SERVICE", 3)) // older than the stored version: ignored
	f.wantLeased(t, "t1")
	f.wantNames(t)
}

func TestApplyEquipmentEvent_ADuplicateSignOffAndARedeliveryReleaseOnce(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.clock.Set(equipT0.Add(30 * time.Minute))
	uc := applyWithRelease(f)
	rlSignedOn(f)
	rlApply(t, uc, signedOn("on-1", "s1", 2, 1))
	off := signedOff("off-1", "s1", 3, 10, "AVAILABLE")

	rlApply(t, uc, off)                                          // releases
	rlApply(t, uc, off)                                          // the same CloudEvents id again: deduped
	f.uc.Sessions = failSessions{f.store}                        // a release attempt now would fail the apply: none may be attempted
	rlApply(t, uc, signedOff("off-2", "s1", 3, 10, "AVAILABLE")) // another id, session already ended: changed = false
	f.wantNames(t, "TaskLeaseReleased", "TaskAvailable")
	if len(f.obs.released) != 1 {
		t.Fatalf("released %v, want once", f.obs.released)
	}
}

// A nil Release is the policy off: the apply behaves exactly as before.
func TestApplyEquipmentEvent_WithoutAReleaseNothingIsReleased(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.clock.Set(equipT0.Add(30 * time.Minute))
	uc := &usecases.ApplyEquipmentEvent{Processed: memory.NewProcessedEventsRepo(), Copy: f.store}
	rlSignedOn(f)
	rlApply(t, uc, signedOn("on-1", "s1", 2, 1), signedOff("off-1", "s1", 3, 10, "OUT_OF_SERVICE"))
	f.wantLeased(t, "t1")
	f.wantNames(t)
}

// A failing release fails the apply with the cause kept, and the processed-event
// mark is released so the redelivery runs the event again instead of skipping it
// as a duplicate. (The in-memory configuration has no transaction, so what the
// task and the copy did before the failure stays; the rollback of all of it is
// proven against Postgres.)
func TestApplyEquipmentEvent_AFailedReleaseFailsTheApplyAndTheMarkIsReleased(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.clock.Set(equipT0.Add(30 * time.Minute))
	processed := memory.NewProcessedEventsRepo()
	uc := &usecases.ApplyEquipmentEvent{Processed: processed, Copy: f.store, Release: f.uc}
	rlSignedOn(f)
	rlApply(t, uc, signedOn("on-1", "s1", 2, 1))
	good := f.uc.Publisher
	f.uc.Publisher = failPublisher{}
	off := availability("av-1", 3, "OUT_OF_SERVICE", 10)

	if err := uc.Execute(context.Background(), off); !errors.Is(err, errRL) {
		t.Fatalf("err = %v, want the release failure kept", err)
	}
	f.uc.Publisher = good
	if isNew, _ := processed.MarkProcessed(context.Background(), "av-1"); !isNew {
		t.Fatal("the mark of a failed apply must be released so the redelivery applies it")
	}
}
