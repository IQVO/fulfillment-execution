//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// hookTasks signals once the use case has read the task; hookCommands signals
// once it has retracted the command row. They let a concurrent transaction
// start exactly between the use case's read and its writes (plan 05b, I1).
//
// After its read the use case waits (at most a second) for the concurrent
// transaction to have taken its own task lock: with the old order that
// happens at once (the read held no lock); with the fixed order the use case
// already holds the lock, the other side blocks, and the wait times out.
type hookTasks struct {
	ports.TaskRepo
	once    sync.Once
	read    chan struct{}
	proceed chan struct{}
}

func (h *hookTasks) FindById(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	t, err := h.TaskRepo.FindById(ctx, id)
	h.once.Do(func() {
		close(h.read)
		select {
		case <-h.proceed:
		case <-time.After(time.Second):
		}
	})
	return t, err
}

// lockSignal closes done once the concurrent transaction holds the task lock.
type lockSignal struct {
	ports.TaskRepo
	once sync.Once
	done chan struct{}
}

func (l *lockSignal) FindById(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	t, err := l.TaskRepo.FindById(ctx, id)
	l.once.Do(func() { close(l.done) })
	return t, err
}

type hookCommands struct {
	ports.TransportCommands
	once      sync.Once
	retracted chan struct{}
}

func (h *hookCommands) Retract(ctx context.Context, id string, now time.Time) (bool, error) {
	ok, err := h.TransportCommands.Retract(ctx, id, now)
	h.once.Do(func() { close(h.retracted) })
	return ok, err
}

// seedUnsent seeds a task with its attempt-1 request still in backoff (an
// unsent REQUEST row due in the future), the state CancelTransportForTask
// retracts from.
func seedUnsent(t *testing.T, tasks *postgres.TaskRepo, cmds *postgres.TransportCommands, id string) (rowID string) {
	t.Helper()
	ctx := context.Background()
	tk := task.New(shared.TaskId(id), task.Pick, shared.NewCPT(time.Now().Add(time.Hour)), shared.OrderRef("ORD-"+id), shared.NewCapabilitySet("pick"), false, false)
	if err := tk.MarkTransportRequested("LPN-1", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if err := tasks.Save(ctx, tk); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	reqID := tk.RequestIDFor(1)
	if err := cmds.Enqueue(ctx, ports.TransportCommand{ID: reqID, TaskID: id, Kind: ports.TransportCommandRequest,
		Payload: ports.TransportRequest{RequestID: reqID, ContainerID: "LPN-1"}, IdempotencyKey: "k-" + reqID,
		NextAttemptAt: now.Add(time.Hour), CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	return reqID
}

// runCancelAgainst runs CancelTransportForTask.Execute for taskID and, right
// after the use case read the task, the concurrent transaction other (which
// receives a channel closed once the use case retracted the row). It returns
// both errors.
func runCancelAgainst(t *testing.T, taskID string, other func(ctx context.Context, tasks ports.TaskRepo, cmds ports.TransportCommands, retracted <-chan struct{}) error) (cancelErr, otherErr error, tasks *postgres.TaskRepo) {
	t.Helper()
	pool := outboxDB(t)
	tasks = postgres.NewTaskRepo(pool)
	cmds := postgres.NewTransportCommands(pool)
	seedUnsent(t, tasks, cmds, taskID)
	uow := postgres.NewUnitOfWork(pool)
	ctx := context.Background()
	ht := &hookTasks{TaskRepo: tasks, read: make(chan struct{}), proceed: make(chan struct{})}
	hc := &hookCommands{TransportCommands: cmds, retracted: make(chan struct{})}
	cancel := &usecases.CancelTransportForTask{Tasks: ht, Commands: hc, Clock: memory.NewFixedClock(time.Now().UTC()), UnitOfWork: uow,
		Config: usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()}}

	done := make(chan error, 2)
	go func() { done <- cancel.Execute(ctx, shared.TaskId(taskID)) }()
	go func() {
		<-ht.read
		done <- uow.Execute(ctx, func(ctx context.Context) error {
			return other(ctx, &lockSignal{TaskRepo: tasks, done: ht.proceed}, cmds, hc.retracted)
		})
	}()
	var errs [2]error
	for i := range errs {
		select {
		case errs[i] = <-done:
		case <-time.After(30 * time.Second):
			t.Fatal("transactions did not finish (a lock wait that never ends)")
		}
	}
	return errs[0], errs[1], tasks
}

func isDeadlock(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40P01"
}

// I1 (lock order): the dispatcher and the fact consumer lock task THEN
// command. CancelTransportForTask used to lock the command (Retract) first
// and the task (Save) second: against that order Postgres aborts one side
// with 40P01. Now it reads the task through the locking FindById inside its
// unit of work, so the two orders agree and both commit.
func TestCancelTransportForTask_LocksTaskThenCommandLikeTheDispatcher(t *testing.T) {
	a, b, _ := runCancelAgainst(t, "lo-order-1", func(ctx context.Context, tasks ports.TaskRepo, cmds ports.TransportCommands, retracted <-chan struct{}) error {
		if _, err := tasks.FindById(ctx, "lo-order-1"); err != nil { // task first, as applyAnswer does
			return err
		}
		<-retracted // old order: cancel now holds the command row
		return cmds.MarkDone(ctx, "lo-order-1-attempt-1", time.Now())
	})
	if isDeadlock(a) || isDeadlock(b) {
		t.Fatalf("deadlock (40P01): cancel err %v, dispatcher-order err %v", a, b)
	}
	if a != nil || b != nil {
		t.Fatalf("both transactions must commit: %v / %v", a, b)
	}
}

// I1 (lost update): a write another transaction commits between the cancel's
// read and its whole-row Save must survive. The claim below used to be
// overwritten by the cancel's stale snapshot.
func TestCancelTransportForTask_DoesNotLoseAConcurrentWrite(t *testing.T) {
	a, b, tasks := runCancelAgainst(t, "lo-lost-1", func(ctx context.Context, tasks ports.TaskRepo, _ ports.TransportCommands, _ <-chan struct{}) error {
		cur, err := tasks.FindById(ctx, "lo-lost-1")
		if err != nil {
			return err
		}
		if err := cur.Claim("ST1", shared.NewCapabilitySet("pick"), time.Now(), 5*time.Minute); err != nil {
			return err
		}
		return tasks.Save(ctx, cur)
	})
	if a != nil || b != nil {
		t.Fatalf("both transactions must commit: cancel %v / claim %v", a, b)
	}
	got, err := tasks.FindById(context.Background(), "lo-lost-1")
	if err != nil || got == nil {
		t.Fatalf("reload: %v %v", got, err)
	}
	if got.Status() != task.Claimed {
		t.Errorf("status = %s, want Claimed (the claim was overwritten by a stale save)", got.Status())
	}
	if tr := got.Transport(); tr.State != task.TransportFailed {
		t.Errorf("transport = %+v, want Failed (the retraction)", tr)
	}
}
