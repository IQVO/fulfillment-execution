package usecases

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

var testNow = time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)

type countingFinds struct {
	ports.TaskRepo
	finds []shared.TaskId
}

func (r *countingFinds) FindById(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	r.finds = append(r.finds, id)
	return r.TaskRepo.FindById(ctx, id)
}

func seedTasks(t *testing.T, ids ...string) *countingFinds {
	t.Helper()
	repo := memory.NewTaskRepo()
	for _, id := range ids {
		tk := task.New(shared.TaskId(id), task.Pick, shared.NewCPT(testNow), shared.OrderRef("o-"+id), shared.NewCapabilitySet("pick"), false, false)
		if err := repo.Save(context.Background(), tk); err != nil {
			t.Fatal(err)
		}
	}
	return &countingFinds{TaskRepo: repo}
}

// The guard answers ErrLockOrder BEFORE the locking statement is sent, allows
// ascending ids and a second ask for an id already held, and does not move on
// a task that is gone.
func TestOrderedTaskLocks_RefusesADescendingRequestBeforeLocking(t *testing.T) {
	ctx := context.Background()
	repo := seedTasks(t, "a", "b", "c")
	l := newOrderedTaskLocks(repo)
	for _, id := range []shared.TaskId{"a", "b", "b", "a", "c"} { // repeats of held ids are fine
		if tk, err := l.lock(ctx, id); err != nil || tk == nil {
			t.Fatalf("lock %s: %v %v", id, tk, err)
		}
	}
	if want := []shared.TaskId{"a", "b", "c"}; len(repo.finds) != 3 {
		t.Fatalf("finds = %v, want one per id %v (a held id is not locked twice)", repo.finds, want)
	}
	before := len(repo.finds)
	if _, err := newOrderedTaskLocks(repo).lockTwo(ctx, "c", "a"); !errors.Is(err, ErrLockOrder) {
		t.Fatalf("descending: err = %v, want ErrLockOrder", err)
	}
	if got := len(repo.finds) - before; got != 1 {
		t.Fatalf("a refused request must not reach the repository: %d finds for the pair, want only the first", got)
	}
}

// lockTwo is a test helper: the first id, then the second.
func (l *orderedTaskLocks) lockTwo(ctx context.Context, first, second shared.TaskId) (*task.Task, error) {
	if _, err := l.lock(ctx, first); err != nil {
		return nil, err
	}
	return l.lock(ctx, second)
}

func TestOrderedTaskLocks_AMissingTaskIsNilAndKeepsTheRank(t *testing.T) {
	ctx := context.Background()
	l := newOrderedTaskLocks(seedTasks(t, "a", "c"))
	if tk, err := l.lock(ctx, "b"); err != nil || tk != nil {
		t.Fatalf("missing task: %v %v", tk, err)
	}
	if _, err := l.lock(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.lock(ctx, "a"); !errors.Is(err, ErrLockOrder) {
		t.Fatalf("a after c: %v, want ErrLockOrder", err)
	}
}
