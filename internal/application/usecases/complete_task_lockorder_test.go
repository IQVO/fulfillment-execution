package usecases_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
	"github.com/claudioed/fulfillment-execution/internal/domain/workbatch"
)

// savedBatches adds the batch write to the lock log: a batch Save is where the
// row lock of the batch is taken in Postgres.
type savedBatches struct {
	ports.WorkBatchRepo
	log *lockLog
}

func (r savedBatches) Save(ctx context.Context, b *workbatch.WorkBatch) error {
	r.log.add("batch save")
	return r.WorkBatchRepo.Save(ctx, b)
}

// completeLockFixture leases the tasks, opens a batch over them in the given
// stop order, and returns a CompleteTask whose every task lock and batch
// touch lands in the log.
func completeLockFixture(t tb, stops ...string) (*rlFixture, *usecases.CompleteTask, *lockLog) {
	t.Helper()
	f := newRLFixture(usecases.EquipmentOn)
	log := &lockLog{}
	for _, id := range stops {
		f.leased(id, rlStation)
		f.picked(id)
	}
	f.openBatch(t, "b1", rlStation, stops...)
	uc := &usecases.CompleteTask{
		Tasks: loggedTasks{TaskRepo: f.tasks, log: log}, Publisher: f.publisher, Clock: f.clock,
		Batches: savedBatches{WorkBatchRepo: loggedBatches{WorkBatchRepo: f.batches, log: log}, log: log},
	}
	return f, uc, log
}

func taskLocks(steps []string) []string {
	var out []string
	for _, s := range steps {
		if strings.HasPrefix(s, "lock ") {
			out = append(out, s)
		}
	}
	return out
}

// The window of the lease release: a release holds the lower id and wants the
// higher, a completion of the higher id wants the lower (its batch's next
// member). Every path that locks more than one task locks them in ascending id
// order, so the completion locks the next member BEFORE the completed task
// when the next member has the lower id, and both before the batch row.
func TestCompleteTask_LocksTheNextMemberBeforeTheCompletedTaskWhenItsIdIsLower(t *testing.T) {
	f, uc, log := completeLockFixture(t, "t-2", "t-1") // t-2 is the first stop, t-1 the next
	if err := uc.Execute(f.ctx, "t-2", rlStation); err != nil {
		t.Fatal(err)
	}
	want := []string{"batch read t-2", "lock t-1", "lock t-2", "batch read t-2", "batch save"}
	if !slices.Equal(log.steps, want) {
		t.Fatalf("steps = %v\nwant    %v", log.steps, want)
	}
}

// A next member with the higher id was already in order; the order is the same
// ascending pass.
func TestCompleteTask_LocksAscendingWhenTheNextMemberHasTheHigherId(t *testing.T) {
	f, uc, log := completeLockFixture(t, "t-1", "t-2")
	if err := uc.Execute(f.ctx, "t-1", rlStation); err != nil {
		t.Fatal(err)
	}
	want := []string{"batch read t-1", "lock t-1", "lock t-2", "batch read t-1", "batch save"}
	if !slices.Equal(log.steps, want) {
		t.Fatalf("steps = %v\nwant    %v", log.steps, want)
	}
}

// The behaviour is unchanged: the member completes, the next stop's work clock
// starts now, and the facts are the same.
func TestCompleteTask_TheNextStopStillStartsItsWorkClock(t *testing.T) {
	f, uc, _ := completeLockFixture(t, "t-2", "t-1")
	if err := uc.Execute(f.ctx, "t-2", rlStation); err != nil {
		t.Fatal(err)
	}
	if got := f.task(t, "t-2").Status(); got != task.Completed {
		t.Fatalf("t-2 = %s, want Completed", got)
	}
	if ws := f.task(t, "t-1").WorkStartedAt(); ws == nil || !ws.Equal(f.clock.Now()) {
		t.Fatalf("t-1 work clock = %v, want %v", ws, f.clock.Now())
	}
	f.wantNames(t, "TaskCompleted")
}

// A task that is in no batch locks only itself, as before.
func TestCompleteTask_ATaskInNoBatchLocksOnlyItself(t *testing.T) {
	f, uc, log := completeLockFixture(t, "t-1")
	f.leased("t-9", rlStation)
	f.picked("t-9")
	if err := uc.Execute(f.ctx, "t-9", rlStation); err != nil {
		t.Fatal(err)
	}
	if got := taskLocks(log.steps); !slices.Equal(got, []string{"lock t-9"}) {
		t.Fatalf("locks = %v, want only t-9", got)
	}
}

// Whatever the stop order and whichever member completes: the task locks come
// in strictly ascending id order, none after the batch row is written, and
// every member that was still open is locked (so the next member, whichever
// it is when the locks are held, is already held).
func TestCompleteTask_PropertyTaskLocksAscendBeforeTheBatchRow(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		n := rapid.IntRange(1, 4).Draw(rt, "members")
		ids := make([]string, n)
		for i := range ids {
			ids[i] = fmt.Sprintf("t-%d", i+1)
		}
		stops := rapid.Permutation(ids).Draw(rt, "stop order")
		done := rapid.SampledFrom(stops).Draw(rt, "completed")
		f, uc, log := completeLockFixture(rt, stops...)
		if err := uc.Execute(f.ctx, shared.TaskId(done), rlStation); err != nil {
			rt.Fatalf("complete %s: %v", done, err)
		}
		locks := taskLocks(log.steps)
		if want := ascendingLocks(ids); !slices.Equal(locks, want) {
			rt.Fatalf("stops %v, completed %s: locks = %v, want %v", stops, done, locks, want)
		}
		lastLock := slices.Index(log.steps, locks[len(locks)-1])
		if save := slices.Index(log.steps, "batch save"); save < lastLock {
			rt.Fatalf("batch saved before the last task lock: %v", log.steps)
		}
	})
}

func ascendingLocks(ids []string) []string {
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	out := make([]string, len(sorted))
	for i, id := range sorted {
		out[i] = "lock " + id
	}
	return out
}

// firstReadBlind answers the first unlocked batch read with "no batch", as when
// the batch forms right after the read.
type firstReadBlind struct {
	ports.WorkBatchRepo
	reads int
}

func (r *firstReadBlind) FindOpenByTaskId(ctx context.Context, id shared.TaskId) (*workbatch.WorkBatch, error) {
	r.reads++
	if r.reads == 1 {
		return nil, nil
	}
	return r.WorkBatchRepo.FindOpenByTaskId(ctx, id)
}

// The one race left: the batch forms between the unlocked read and the locks,
// and its next member has a LOWER id than the task already locked. The guard
// refuses the lock before it is asked for (a refusal, not a wait, so no
// deadlock), nothing is saved, nothing is published, and the lease is intact.
func TestCompleteTask_ABatchFormedAfterTheReadIsRefusedNotWaitedFor(t *testing.T) {
	f, uc, _ := completeLockFixture(t, "t-2", "t-1")
	uc.Batches = &firstReadBlind{WorkBatchRepo: f.batches}

	err := uc.Execute(f.ctx, "t-2", rlStation)
	if !errors.Is(err, usecases.ErrLockOrder) {
		t.Fatalf("err = %v, want ErrLockOrder", err)
	}
	f.wantLeased(t, "t-2")
	f.wantLeased(t, "t-1")
	f.wantNames(t)
}
