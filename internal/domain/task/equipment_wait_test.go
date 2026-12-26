package task_test

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

func equipmentTask(id string) *task.Task {
	return task.New(shared.TaskId(id), task.Replenish, shared.NewCPT(now.Add(time.Hour)), "order-1",
		shared.NewCapabilitySet("replenish", "access:LIFT_HIGH", "hu:pallet"), false, false)
}

func TestEquipmentNeeds_AreTheEquipmentNamespacesOnly(t *testing.T) {
	got := equipmentTask("t1").EquipmentNeeds()
	want := shared.NewCapabilitySet("access:LIFT_HIGH", "hu:pallet")
	if len(got) != len(want) || !got.HasAll(want) {
		t.Fatalf("EquipmentNeeds = %v, want %v", got, want)
	}
	if n := newPickTask().EquipmentNeeds(); len(n) != 0 {
		t.Fatalf("a task with path capabilities only needs no equipment, got %v", n)
	}
}

func TestEquipmentWait_StartsEmpty(t *testing.T) {
	tk := equipmentTask("t1")
	if tk.EquipmentWaitSince() != nil || tk.EquipmentWaitReportedAt() != nil {
		t.Fatal("a new task is not waiting")
	}
}

func TestNoteEquipmentWait_StampsTheFirstSightingOnly(t *testing.T) {
	tk := equipmentTask("t1")
	if err := tk.NoteEquipmentWait(now); err != nil {
		t.Fatal(err)
	}
	if err := tk.NoteEquipmentWait(now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if s := tk.EquipmentWaitSince(); s == nil || !s.Equal(now) {
		t.Fatalf("since = %v, want the first sighting %v", s, now)
	}
}

func TestEquipmentWaitDue_NeedsAStampAndTheGraceElapsed(t *testing.T) {
	tk := equipmentTask("t1")
	grace := 5 * time.Minute
	if tk.EquipmentWaitDue(now.Add(time.Hour), grace) {
		t.Fatal("never seen waiting is never due")
	}
	_ = tk.NoteEquipmentWait(now)
	if tk.EquipmentWaitDue(now.Add(grace-time.Nanosecond), grace) {
		t.Fatal("one instant before the grace is not due")
	}
	if !tk.EquipmentWaitDue(now.Add(grace), grace) {
		t.Fatal("exactly the grace is due (the boundary every deadline here uses)")
	}
	if err := tk.ReportEquipmentWait(now.Add(grace)); err != nil {
		t.Fatal(err)
	}
	if tk.EquipmentWaitDue(now.Add(time.Hour), grace) {
		t.Fatal("a reported task is never due again")
	}
}

func TestReportEquipmentWait_OncePerEpisode(t *testing.T) {
	tk := equipmentTask("t1")
	if err := tk.ReportEquipmentWait(now); !errors.Is(err, task.ErrEquipmentWaitNotNoted) {
		t.Fatalf("report before a sighting: err = %v, want ErrEquipmentWaitNotNoted", err)
	}
	_ = tk.NoteEquipmentWait(now)
	if err := tk.ReportEquipmentWait(now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if r := tk.EquipmentWaitReportedAt(); r == nil || !r.Equal(now.Add(time.Minute)) {
		t.Fatalf("reported_at = %v", r)
	}
	if err := tk.ReportEquipmentWait(now.Add(2 * time.Minute)); !errors.Is(err, task.ErrEquipmentWaitReported) {
		t.Fatalf("second report: err = %v, want ErrEquipmentWaitReported", err)
	}
	if r := tk.EquipmentWaitReportedAt(); !r.Equal(now.Add(time.Minute)) {
		t.Fatal("a refused report must not move reported_at")
	}
}

func TestEquipmentWait_OnlyAPendingTaskWaits(t *testing.T) {
	claimed := equipmentTask("t1")
	_ = claimed.Claim("s1", shared.NewCapabilitySet("replenish", "access:LIFT_HIGH", "hu:pallet"), now, time.Minute)
	if err := claimed.NoteEquipmentWait(now); !errors.Is(err, task.ErrNotPending) {
		t.Fatalf("note on a claimed task: err = %v, want ErrNotPending", err)
	}
	if err := claimed.ReportEquipmentWait(now); !errors.Is(err, task.ErrNotPending) {
		t.Fatalf("report on a claimed task: err = %v, want ErrNotPending", err)
	}
	transport := equipmentTask("t2").WithTransport(task.Transport{State: task.TransportRequested, ContainerID: "C1", Attempt: 1})
	transport = task.Rehydrate(transport.Id(), transport.Type(), task.AwaitingContainer, transport.CPT(), "o", transport.RequiredCapabilities(), nil, false, false, nil)
	if err := transport.NoteEquipmentWait(now); !errors.Is(err, task.ErrNotPending) {
		t.Fatalf("note on an AwaitingContainer task: err = %v, want ErrNotPending", err)
	}
}

func TestEquipmentWait_AClaimEndsTheEpisode(t *testing.T) {
	tk := equipmentTask("t1")
	_ = tk.NoteEquipmentWait(now)
	_ = tk.ReportEquipmentWait(now.Add(time.Minute))
	if err := tk.Claim("s1", shared.NewCapabilitySet("replenish", "access:LIFT_HIGH", "hu:pallet"), now.Add(2*time.Minute), time.Minute); err != nil {
		t.Fatal(err)
	}
	if tk.EquipmentWaitSince() != nil || tk.EquipmentWaitReportedAt() != nil {
		t.Fatal("a claim must clear both stamps")
	}
}

func TestEquipmentWait_AReleaseStartsANewEpisode(t *testing.T) {
	tk := equipmentTask("t1")
	caps := shared.NewCapabilitySet("replenish", "access:LIFT_HIGH", "hu:pallet")
	_ = tk.Claim("s1", caps, now, time.Hour)
	// A stamp left by a stale writer must not survive the release.
	tk = tk.WithEquipmentWait(&now, &now)
	if err := tk.ReleaseLease("s1", now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if tk.EquipmentWaitSince() != nil || tk.EquipmentWaitReportedAt() != nil {
		t.Fatal("a release must clear both stamps: the next wait is a new episode")
	}
	if err := tk.NoteEquipmentWait(now.Add(2 * time.Minute)); err != nil {
		t.Fatalf("the released task can be seen waiting again: %v", err)
	}
}

func TestEquipmentWait_ALeaseExpiryStartsANewEpisode(t *testing.T) {
	tk := equipmentTask("t1")
	_ = tk.Claim("s1", shared.NewCapabilitySet("replenish", "access:LIFT_HIGH", "hu:pallet"), now, time.Minute)
	tk = tk.WithEquipmentWait(&now, &now)
	if !tk.ExpireLeaseIfDue(now.Add(time.Hour)) {
		t.Fatal("the lease should expire")
	}
	if tk.EquipmentWaitSince() != nil || tk.EquipmentWaitReportedAt() != nil {
		t.Fatal("an expiry must clear both stamps")
	}
}

func TestClearEquipmentWaitSince_KeepsAReport(t *testing.T) {
	tk := equipmentTask("t1")
	_ = tk.NoteEquipmentWait(now)
	tk.ClearEquipmentWaitSince()
	if tk.EquipmentWaitSince() != nil {
		t.Fatal("since must clear")
	}
	_ = tk.NoteEquipmentWait(now)
	_ = tk.ReportEquipmentWait(now)
	tk.ClearEquipmentWaitSince()
	if tk.EquipmentWaitReportedAt() == nil {
		t.Fatal("clearing the sighting must not erase a report: only a new episode does")
	}
}

func TestWithEquipmentWait_CopiesTheTimes(t *testing.T) {
	since, rep := now, now.Add(time.Minute)
	tk := equipmentTask("t1").WithEquipmentWait(&since, &rep)
	since = since.Add(time.Hour)
	if s := tk.EquipmentWaitSince(); !s.Equal(now) {
		t.Fatal("the task must not alias the caller's time")
	}
}

// waitRun is one random run of operations over a task and what the oracle
// counted.
type waitRun struct {
	tk      *task.Task
	clock   time.Time
	reports int
}

var waitCaps = shared.NewCapabilitySet("replenish", "access:LIFT_HIGH", "hu:pallet")

func (r *waitRun) step(rt *rapid.T, op int) {
	switch op {
	case 0:
		_ = r.tk.NoteEquipmentWait(r.clock)
	case 1:
		before := r.tk.EquipmentWaitReportedAt() != nil
		if err := r.tk.ReportEquipmentWait(r.clock); err == nil {
			if before {
				rt.Fatal("a second report in one episode succeeded")
			}
			r.reports++
		}
	case 2:
		_ = r.tk.Claim("s1", waitCaps, r.clock, time.Minute)
	case 3:
		_ = r.tk.ReleaseLease("s1", r.clock)
	case 4:
		r.tk.ExpireLeaseIfDue(r.clock)
	case 5:
		r.tk.ClearEquipmentWaitSince()
	}
}

func (r *waitRun) check(rt *rapid.T) {
	stamped := r.tk.EquipmentWaitSince() != nil || r.tk.EquipmentWaitReportedAt() != nil
	if r.tk.Status() != task.Pending && stamped {
		rt.Fatalf("status %s carries wait stamps", r.tk.Status())
	}
	if r.tk.EquipmentWaitReportedAt() != nil && r.tk.EquipmentWaitSince() == nil {
		rt.Fatal("reported without ever being seen waiting")
	}
	if r.tk.EquipmentWaitReportedAt() != nil && r.reports == 0 {
		rt.Fatal("a report stamp with no counted report")
	}
}

// Property: over any sequence of operations a task is reported at most once per
// episode, a task that is not Pending carries no stamps, and a report is never
// stamped without a sighting.
func TestEquipmentWait_Property(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		r := &waitRun{tk: equipmentTask("t1"), clock: now}
		for i := 0; i < rapid.IntRange(1, 40).Draw(rt, "steps"); i++ {
			r.clock = r.clock.Add(time.Duration(rapid.IntRange(1, 600).Draw(rt, "dt")) * time.Second)
			r.step(rt, rapid.IntRange(0, 5).Draw(rt, "op"))
			r.check(rt)
		}
	})
}
