package usecases_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
	"github.com/claudioed/fulfillment-execution/internal/domain/workbatch"
)

// lockLog records, in call order, every row lock the release takes on a task
// ("lock <id>", FindById is FOR UPDATE) and every touch of a batch ("batch ...").
type lockLog struct {
	mu    sync.Mutex
	steps []string
}

func (l *lockLog) add(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.steps = append(l.steps, s)
}

type loggedTasks struct {
	ports.TaskRepo
	log *lockLog
}

func (r loggedTasks) FindById(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	r.log.add("lock " + string(id))
	return r.TaskRepo.FindById(ctx, id)
}

type loggedBatches struct {
	ports.WorkBatchRepo
	log *lockLog
}

func (r loggedBatches) FindOpenByTaskId(ctx context.Context, id shared.TaskId) (*workbatch.WorkBatch, error) {
	r.log.add("batch read " + string(id))
	return r.WorkBatchRepo.FindOpenByTaskId(ctx, id)
}

// The release locks ALL the tasks it will change first, in ascending id order,
// whatever order the read returned them in, and only then touches batches.
func TestReleaseLeases_LocksEveryTaskAscendingBeforeAnyBatch(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	log := &lockLog{}
	f.uc.Tasks = loggedTasks{TaskRepo: f.tasks, log: log}
	f.uc.Batches = loggedBatches{WorkBatchRepo: f.batches, log: log}
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	for _, id := range []string{"t-30", "t-10", "t-20"} {
		f.leased(id, rlStation, "access:LIFT_HIGH")
	}
	f.openBatch(t, "b1", rlStation, "t-30", "t-10", "t-20")
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)

	f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end})
	want := []string{"lock t-10", "lock t-20", "lock t-30", "batch read t-10", "batch read t-20", "batch read t-30"}
	if !slices.Equal(log.steps, want) {
		t.Fatalf("steps = %v\nwant    %v", log.steps, want)
	}
}

// Candidates from several stations are locked in ONE ascending pass, not one
// ascending pass per station.
func TestReleaseLeases_SeveralStationsShareOneAscendingLockPass(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	log := &lockLog{}
	f.uc.Tasks = loggedTasks{TaskRepo: f.tasks, log: log}
	f.station("S-13", "A-200", "pick")
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.signOn("s2", rlUnit1, "S-13", "A-200", rlLiftCaps)
	f.leased("t-2", rlStation, "access:LIFT_HIGH")
	f.leased("t-1", "S-13", "access:LIFT_HIGH")
	f.leased("t-3", rlStation, "access:LIFT_HIGH")
	f.unitStatus(rlUnit1, "OUT_OF_SERVICE")

	f.run(t, usecases.LeaseReleaseTrigger{UnitUnusable: rlUnit1})
	if want := []string{"lock t-1", "lock t-2", "lock t-3"}; !slices.Equal(log.steps, want) {
		t.Fatalf("steps = %v, want %v", log.steps, want)
	}
}

// staleClaimed answers FindClaimedByStation from a snapshot taken earlier, the
// way an unlocked read does when the world moves before the locks are taken.
type staleClaimed struct {
	ports.TaskRepo
	snapshot []*task.Task
}

func (r staleClaimed) FindClaimedByStation(context.Context, shared.StationId) ([]*task.Task, error) {
	return r.snapshot, nil
}

// A task that completed (or moved to another station) between the unlocked read
// and the lock is found changed under the lock and left alone: nothing saved,
// nothing published.
func TestReleaseLeases_ATaskThatChangedBeforeItsLockIsLeftAlone(t *testing.T) {
	f := newRLFixture(usecases.EquipmentOn)
	f.station("S-13", "A-200", "pick", "access:LIFT_HIGH")
	f.signOn("s1", rlUnit1, rlStation, rlWho, rlLiftCaps)
	f.leased("done", rlStation, "access:LIFT_HIGH")
	f.leased("moved", rlStation, "access:LIFT_HIGH")
	snapshot, err := f.tasks.FindClaimedByStation(f.ctx, rlStation)
	if err != nil || len(snapshot) != 2 {
		t.Fatalf("snapshot = %v %v", snapshot, err)
	}
	f.picked("done")
	done := f.task(t, "done")
	if err := done.Complete(rlStation, epoch); err != nil {
		t.Fatal(err)
	}
	_ = f.tasks.Save(f.ctx, done)
	moved := f.task(t, "moved") // its lease runs out and S-13 claims it
	f.clock.Advance(2 * time.Hour)
	if !moved.ExpireLeaseIfDue(f.clock.Now()) {
		t.Fatal("the lease must have expired")
	}
	if err := moved.Claim("S-13", shared.NewCapabilitySet("pick", "access:LIFT_HIGH"), f.clock.Now(), time.Hour); err != nil {
		t.Fatal(err)
	}
	_ = f.tasks.Save(f.ctx, moved)
	f.uc.Tasks = staleClaimed{TaskRepo: f.tasks, snapshot: snapshot}
	end := f.signOff("s1", rlUnit1, rlStation, rlWho, epoch)

	if n := f.run(t, usecases.LeaseReleaseTrigger{SessionEnded: &end}); n != 0 {
		t.Fatalf("released = %d, want 0", n)
	}
	if got := f.task(t, "done").Status(); got != task.Completed {
		t.Fatalf("done: %s", got)
	}
	if l := f.task(t, "moved").Lease(); l == nil || l.StationId != "S-13" {
		t.Fatalf("moved: lease = %v, want S-13's untouched", l)
	}
	f.wantNames(t)
}
