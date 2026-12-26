package usecases_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// A sign-off that ended the session releases the task leased on its need; the
// task is Pending again, TaskLeaseReleased and TaskAvailable follow in that
// order, and the observer counts it.
func TestReleaseLeases_SignOffReleasesTheTaskLeasedOnItsNeed(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)

	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 1 {
		t.Fatalf("released = %d, want 1", n)
	}
	f.wantReleased(t, "t1")
	f.wantNames(t, "TaskLeaseReleased", "TaskAvailable")
	got := f.released()[0]
	if got.TaskId != "t1" || got.TaskType != "PICK" || got.StationId != rlStation ||
		got.Reason != shared.LeaseReleaseEquipmentSignedOff || !got.OccurredAt().Equal(epoch) {
		t.Fatalf("event = %+v", got)
	}
	if len(f.obs.released) != 1 || f.obs.released[0] != "PICK/EQUIPMENT_SIGNED_OFF" || len(f.obs.would) != 0 {
		t.Fatalf("observer = %+v", f.obs)
	}
}

// A unit that left service while its session is still open releases with the
// other reason.
func TestReleaseLeases_AUnitThatLeftServiceReleasesWithItsOwnReason(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	f.unitStatus(rlUnit1, "OUT_OF_SERVICE")

	if n := f.run(t, usecases.LeaseReleaseTrigger{UnitUnusable: rlUnit1}); n != 1 {
		t.Fatalf("released = %d, want 1", n)
	}
	f.wantReleased(t, "t1")
	if r := f.released(); len(r) != 1 || r[0].Reason != shared.LeaseReleaseEquipmentUnavailable {
		t.Fatalf("events = %+v", r)
	}
}

// A task needing nothing in the equipment namespaces is never released, even
// with no grants at all.
func TestReleaseLeases_ATaskNeedingNothingIsKept(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("plain", rlStation)
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)

	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 0 {
		t.Fatalf("released = %d, want 0", n)
	}
	f.wantLeased(t, "plain")
	f.wantNames(t)
}

// A task whose need another unit the occupant holds still meets is kept; it is
// released once that unit goes too.
func TestReleaseLeases_ANeedMetByASecondUnitIsKept(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.signOn("s2", rlUnit2, rlStation, rlWho, shared.NewCapabilitySet("access:LIFT_HIGH"))
	f.leased("t1", rlStation, "access:LIFT_HIGH")

	end1 := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)
	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end1}); n != 0 {
		t.Fatalf("with a second unit: released = %d, want 0", n)
	}
	f.wantLeased(t, "t1")

	end2 := f.signOff("s2", rlUnit2, rlStation, rlWho, epoch)
	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end2}); n != 1 {
		t.Fatalf("after the second sign-off: released = %d, want 1", n)
	}
	f.wantReleased(t, "t1")
}

// Only the needs the station no longer holds count: a task needing two classes
// keeps its lease while both are held and loses it when one goes.
func TestReleaseLeases_ReleasesWhenAnyNeedIsNoLongerHeld(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, rlStation, rlWho, shared.NewCapabilitySet("access:LIFT_HIGH"))
	f.signOn("s2", rlUnit2, rlStation, rlWho, shared.NewCapabilitySet("hu:pallet"))
	f.leased("t1", rlStation, "access:LIFT_HIGH", "hu:pallet")
	end := f.signOff("s2", rlUnit2, rlStation, rlWho, epoch)

	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 1 {
		t.Fatalf("released = %d, want 1", n)
	}
	f.wantReleased(t, "t1")
}

// The grants are the CURRENT occupant's: a session left open by the previous
// person grants the next one nothing, and an empty station holds nothing.
func TestReleaseLeases_OnlyTheCurrentOccupantsGrantsCount(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, rlStation, "A-OLD", rlLiftCaps) // somebody else's open session
	f.signOn("s2", rlUnit2, rlStation, rlWho, shared.NewCapabilitySet("hu:pallet"))
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	f.unitStatus(rlUnit2, "CHARGING")

	if n := f.run(t, usecases.LeaseReleaseTrigger{UnitUnusable: rlUnit2}); n != 1 {
		t.Fatalf("released = %d, want 1 (the old session grants nothing to this occupant)", n)
	}

	f2 := newRLFixture(usecases.EquipmentOn)
	f2.station(rlStation, "", "pick") // nobody checked in any more
	f2.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f2.leased("t1", rlStation, "access:LIFT_HIGH")
	f2.unitStatus(rlUnit1, "OUT_OF_SERVICE")
	if n := f2.run(t, usecases.LeaseReleaseTrigger{UnitUnusable: rlUnit1}); n != 1 {
		t.Fatalf("empty station: released = %d, want 1", n)
	}
}

// A task whose only missing capability is a path one (not in the equipment
// namespaces) is never released: the release is about equipment, nothing else.
func TestReleaseLeases_APathCapabilityTheStationLostIsNotTheReleasesBusiness(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.station(rlStation, string(rlWho), "pick", "zone-b")
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "zone-b")         // leased while the station held zone-b
	f.station(rlStation, string(rlWho), "pick") // ...which it no longer registers
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)

	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 0 {
		t.Fatalf("released = %d, want 0", n)
	}
	f.wantLeased(t, "t1")
}

// The site gate of the claim applies: a task the policy never matched against
// grants is never released.
func TestReleaseLeases_ATaskOutsideThePolicySitesIsKept(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn, "WH9") // the seeded tasks are at WH1
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)

	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 0 {
		t.Fatalf("released = %d, want 0", n)
	}
	f.wantLeased(t, "t1")
}

// Only a live lease of the affected station is released: another station's,
// a Pending task, a completed one, and an expired lease (the sweep's) are left.
func TestReleaseLeases_LeavesWhatIsNotItsToRelease(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.station("S-13", "A-200", "pick")
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("other-station", "S-13", "access:LIFT_HIGH")
	f.pending("pending", "access:LIFT_HIGH")
	done := f.leased("done", rlStation, "access:LIFT_HIGH")
	done.WithPickPlan(done.PickPlan(), 1)
	if err := done.Complete(rlStation, epoch.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	_ = f.tasks.Save(f.ctx, done)
	f.leased("expiring", rlStation, "access:LIFT_HIGH")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)

	f.clock.Advance(2 * time.Hour) // every lease of the fixture is now expired
	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 0 {
		t.Fatalf("released = %d, want 0", n)
	}
	f.wantLeased(t, "expiring")
	f.wantLeased(t, "other-station")
	f.wantNames(t)
}

// A sign-off stamped a few milliseconds ahead of this host's clock is not still
// counted: the grants are read at the later of the clock and the session's end.
func TestReleaseLeases_ASignOffAheadOfTheClockIsNotStillCounted(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch.Add(5*time.Second))

	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 1 {
		t.Fatalf("released = %d, want 1", n)
	}
	f.wantReleased(t, "t1")
}

// A sign-off whose session is held at no station released nothing: it granted
// nothing anywhere, and nothing is asked of the other stations.
func TestReleaseLeases_ASessionWithNoStationAffectsNoStation(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, "", rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH") // leased on a need nothing here grants
	end := f.signOff("s1", rlUnit1, "", rlWho, epoch)

	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 0 {
		t.Fatalf("released = %d, want 0", n)
	}
	f.wantLeased(t, "t1")
}

// The release is idempotent by state: the same trigger again releases nothing
// and publishes nothing more.
func TestReleaseLeases_AReplayFindsNothingToDo(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)
	trig := usecases.LeaseReleaseTrigger{SessionEnded: &end}

	if n := f.run(t, trig); n != 1 {
		t.Fatalf("first run released %d, want 1", n)
	}
	if n := f.run(t, trig); n != 0 {
		t.Fatalf("second run released %d, want 0", n)
	}
	f.wantNames(t, "TaskLeaseReleased", "TaskAvailable")
	if len(f.obs.released) != 1 {
		t.Fatalf("observer counted %v, want one release", f.obs.released)
	}
}

// Both triggers on one event release a station once, as signed off.
func TestReleaseLeases_BothTriggersReleaseOnceAsSignedOff(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)
	f.unitStatus(rlUnit1, "OUT_OF_SERVICE")

	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end, UnitUnusable: rlUnit1}); n != 1 {
		t.Fatalf("released = %d, want 1", n)
	}
	if r := f.released(); len(r) != 1 || r[0].Reason != shared.LeaseReleaseEquipmentSignedOff {
		t.Fatalf("events = %+v, want one SIGNED_OFF", r)
	}
}

// A unit shared by two stations releases at both, each with its own tasks.
func TestReleaseLeases_AUnitWithSessionsAtTwoStationsReleasesAtBoth(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.station("S-13", "A-200", "pick")
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.signOn("s2", rlUnit1, "S-13", "A-200", rlLiftCaps)
	f.leased("t-b", "S-13", "access:LIFT_HIGH")
	f.leased("t-a", rlStation, "access:LIFT_HIGH")
	f.unitStatus(rlUnit1, "AWAITING_INSPECTION")

	if n := f.run(t, usecases.LeaseReleaseTrigger{UnitUnusable: rlUnit1}); n != 2 {
		t.Fatalf("released = %d, want 2", n)
	}
	f.wantNames(t, "TaskLeaseReleased", "TaskAvailable", "TaskLeaseReleased", "TaskAvailable")
	if r := f.released(); r[0].TaskId != "t-a" || r[1].TaskId != "t-b" {
		t.Fatalf("release order = %s, %s; want ascending task ids", r[0].TaskId, r[1].TaskId)
	}
}

// off builds nothing and reads nothing; shadow computes what on would release,
// counts it, and changes and publishes nothing.
func TestReleaseLeases_OffReadsNothingShadowOnlyCounts(t *testing.T) {
	off := newRLFixture(usecases.EquipmentOff)
	off.uc.Sessions, off.uc.Grants, off.uc.Stations = nil, nil, nil // any read would panic
	if n, err := off.uc.Execute(off.ctx, usecases.LeaseReleaseTrigger{UnitUnusable: rlUnit1}); err != nil || n != 0 {
		t.Fatalf("off: %d %v", n, err)
	}

	f := newRLFixture(usecases.EquipmentShadow)
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)
	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 0 {
		t.Fatalf("shadow released %d, want 0", n)
	}
	f.wantLeased(t, "t1")
	f.wantNames(t)
	if len(f.obs.would) != 1 || f.obs.would[0] != "PICK/EQUIPMENT_SIGNED_OFF" || len(f.obs.released) != 0 {
		t.Fatalf("observer = %+v", f.obs)
	}
}

// A work batch of leased members is kept in step: the member leaves it, and the
// batch is abandoned (WorkBatchAbandoned) when no member remains, in the same
// release.
func TestReleaseLeases_DetachesBatchMembersAndAbandonsTheEmptyBatch(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	f.leased("t2", rlStation, "access:LIFT_HIGH")
	f.openBatch(t, "b1", rlStation, "t1", "t2")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)

	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 2 {
		t.Fatalf("released = %d, want 2", n)
	}
	f.wantNames(t, "TaskLeaseReleased", "TaskAvailable", "TaskLeaseReleased", "TaskAvailable", "WorkBatchAbandoned")
	b, err := f.batches.FindById(f.ctx, "b1")
	if err != nil || b == nil || b.Status() != "ABANDONED" {
		t.Fatalf("batch = %v %v, want abandoned", b, err)
	}
	if open, _ := f.batches.FindOpenByStation(f.ctx, rlStation); open != nil {
		t.Fatalf("the station must not stay blocked by an open batch: %v", open.Id())
	}
}

// A batch with a member that keeps its lease stays open with that member.
func TestReleaseLeases_AKeptMemberKeepsTheBatchOpen(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	f.leased("t2", rlStation) // needs nothing
	f.openBatch(t, "b1", rlStation, "t1", "t2")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)

	f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end})
	f.wantNames(t, "TaskLeaseReleased", "TaskAvailable")
	if open, _ := f.batches.FindOpenByStation(f.ctx, rlStation); open == nil {
		t.Fatal("the batch must stay open for the kept member")
	}
}

// A batch repository that is not wired (the pre-batching configuration) leaves
// the release exactly as it is without batches.
func TestReleaseLeases_NoBatchRepositoryIsAPlainRelease(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.uc.Batches = nil
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)
	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 1 {
		t.Fatalf("released = %d, want 1", n)
	}
}

// Whoever commits first wins between the release and the lease sweep: after a
// release the sweep finds nothing; after the sweep the release finds nothing.
func TestReleaseLeases_RacesWithTheLeaseSweepWhoeverIsFirstWins(t *testing.T) {
	for _, releaseFirst := range []bool{true, false} {
		f := newRLFixture(usecases.EquipmentOn)
		f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
		f.leased("t1", rlStation, "access:LIFT_HIGH")
		end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)
		sweep := &usecases.ExpireLeases{Tasks: f.tasks, Publisher: f.publisher, Clock: f.clock, Batches: f.batches}
		trig := usecases.LeaseReleaseTrigger{SessionEnded: &end}

		var released, swept int
		if releaseFirst {
			released = f.run(t, trig)
			f.clock.Advance(2 * time.Hour)
			swept, _ = sweep.Execute(f.ctx)
		} else {
			f.clock.Advance(2 * time.Hour) // the lease runs out, the sweep gets there first
			swept, _ = sweep.Execute(f.ctx)
			released = f.run(t, trig)
		}
		if released+swept != 1 {
			t.Fatalf("releaseFirst=%v: released %d, swept %d, want exactly one of them", releaseFirst, released, swept)
		}
		f.wantReleased(t, "t1")
	}
}

// A task completed meanwhile is not released and nothing is published for it.
func TestReleaseLeases_ACompletedTaskIsNotReleased(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)
	f.picked("t1")
	complete := &usecases.CompleteTask{Tasks: f.tasks, Publisher: f.publisher, Clock: f.clock}
	if err := complete.Execute(f.ctx, "t1", rlStation); err != nil {
		t.Fatal(err)
	}
	before := len(f.publisher.Events())

	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 0 {
		t.Fatalf("released = %d, want 0", n)
	}
	if got := f.task(t, "t1").Status(); got != task.Completed {
		t.Fatalf("status = %s, want Completed", got)
	}
	if len(f.publisher.Events()) != before {
		t.Fatalf("a completed task published %v", f.names()[before:])
	}
}

// Failures fail the whole release (the caller's unit of work rolls back and the
// consumer retries the event): a failing read, a failing save, a failing
// publish.
func TestReleaseLeases_AFailureFailsTheWholeRelease(t *testing.T) {
	failing := map[string]func(f *rlFixture){
		"stations": func(f *rlFixture) { f.uc.Stations = failStations{f.stations} },
		"grants":   func(f *rlFixture) { f.uc.Grants = failGrants{} },
		"sessions": func(f *rlFixture) { f.uc.Sessions = failSessions{f.store} },
		"tasks":    func(f *rlFixture) { f.uc.Tasks = failTasks{f.tasks} },
		"publish":  func(f *rlFixture) { f.uc.Publisher = failPublisher{} },
	}
	for name, arm := range failing {
		t.Run(name, func(t *testing.T) {
			f := newRLFixture(usecases.EquipmentOn)
			f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
			f.leased("t1", rlStation, "access:LIFT_HIGH")
			end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)
			arm(f)
			_, err := f.uc.Execute(f.ctx, usecases.LeaseReleaseTrigger{SessionEnded: &end})
			if !errors.Is(err, errRL) {
				t.Fatalf("err = %v, want the storage failure", err)
			}
			if len(f.obs.released) != 0 {
				t.Fatalf("a failed release was counted: %v", f.obs.released)
			}
		})
	}
}

// The log of a shadow decision never carries a line break from an external
// value.
func TestReleaseLeases_ShadowLogsStripLineBreaks(t *testing.T) {
	f := newRLFixture(usecases.EquipmentShadow)
	rec := &logRecorder{}
	f.uc.Logger = newRecordingLogger(rec)
	evil := shared.StationId("S-12")
	f.signOn("s1", rlUnit1, evil, rlWho, rlLiftCaps)
	f.leased("t1\nforged", evil, "access:LIFT_HIGH")
	end := f.signOff("s1", rlUnit1, evil, rlWho, epoch)
	f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end})
	if len(rec.lines) == 0 {
		t.Fatal("shadow must log what it would release at DEBUG")
	}
	for _, l := range rec.lines {
		if strings.ContainsAny(l, "\r\n") {
			t.Fatalf("a log value kept a line break: %q", l)
		}
	}
}

// Under shadow a failing computation never fails the equipment event: it is
// logged at WARN and the apply goes on. Under on the same failure is returned.
func TestReleaseLeases_ShadowNeverFailsTheEventOnAFailedRead(t *testing.T) {
	f := newRLFixture(usecases.EquipmentShadow)
	rec := &logRecorder{}
	f.uc.Logger = newRecordingLogger(rec)
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("t1", rlStation, "access:LIFT_HIGH")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)
	f.uc.Sessions = failSessions{f.store}

	if n, err := f.uc.Execute(f.ctx, usecases.LeaseReleaseTrigger{SessionEnded: &end}); err != nil || n != 0 {
		t.Fatalf("shadow: %d %v, want 0 and no error", n, err)
	}
	if len(rec.lines) == 0 {
		t.Fatal("the failure must be logged")
	}
	f.uc.Policy.Mode = usecases.EquipmentOn
	if _, err := f.uc.Execute(f.ctx, usecases.LeaseReleaseTrigger{SessionEnded: &end}); !errors.Is(err, errRL) {
		t.Fatalf("on: err = %v, want the failure", err)
	}
}
