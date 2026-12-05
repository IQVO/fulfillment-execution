package usecases_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// I1: every transport path locks the task row FIRST (FindById is FOR UPDATE
// inside a unit of work), then the command row. These spies record the
// order and whether the task read ran inside the unit of work.
type opLog struct{ ops []string }

func (l *opLog) add(op string) { l.ops = append(l.ops, op) }

type spyTasks struct {
	*memory.TaskRepo
	log *opLog
}

func (s *spyTasks) FindById(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	if inScope(ctx) {
		s.log.add("task.find(in-uow)")
	} else {
		s.log.add("task.find(outside-uow)")
	}
	return s.TaskRepo.FindById(ctx, id)
}

func (s *spyTasks) Save(ctx context.Context, t *task.Task) error {
	s.log.add("task.save")
	return s.TaskRepo.Save(ctx, t)
}

type spyCommands struct {
	ports.TransportCommands
	log *opLog
}

func (s *spyCommands) Retract(ctx context.Context, id string, now time.Time) (bool, error) {
	s.log.add("cmd.retract")
	return s.TransportCommands.Retract(ctx, id, now)
}

func (s *spyCommands) Enqueue(ctx context.Context, c ports.TransportCommand) error {
	s.log.add("cmd.enqueue")
	return s.TransportCommands.Enqueue(ctx, c)
}

func newCancel(f *sagaFixture, log *opLog) *usecases.CancelTransportForTask {
	return &usecases.CancelTransportForTask{Tasks: &spyTasks{TaskRepo: f.tasks, log: log},
		Commands: &spyCommands{TransportCommands: f.commands, log: log}, Clock: f.clock, UnitOfWork: f.uow, Kicker: f.kicker,
		Config: usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()}}
}

// The cancel of an in-flight transport reads the task INSIDE its unit of
// work (never an unlocked autocommit read) and before any command write.
func TestCancelTransportForTask_ReadsTheTaskInsideTheUnitOfWorkAndFirst(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	log := &opLog{}
	if err := newCancel(f, log).Execute(context.Background(), "rep1"); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(log.ops, "task.find(in-uow)") || slices.Contains(log.ops, "task.find(outside-uow)") {
		t.Fatalf("the task must be read inside the unit of work only: %v", log.ops)
	}
	if log.ops[0] != "task.find(in-uow)" {
		t.Fatalf("lock order is task THEN command, got %v", log.ops)
	}
	if !slices.Contains(log.ops, "cmd.enqueue") {
		t.Fatalf("the CANCEL command must still be enqueued: %v", log.ops)
	}
}

// Retracting an unsent request: find (lock the task), then retract, then
// save, all inside the unit of work.
func TestCancelTransportForTask_RetractLocksTheTaskBeforeTheCommand(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	if err := f.fact(usecases.TransportFactRejected, "rep1-attempt-1", "CONTAINER_BUSY"); err != nil {
		t.Fatal(err)
	}
	log := &opLog{}
	if err := newCancel(f, log).Execute(context.Background(), "rep1"); err != nil {
		t.Fatal(err)
	}
	want := []string{"task.find(in-uow)", "cmd.retract", "task.save"}
	if !slices.Equal(log.ops, want) {
		t.Fatalf("ops = %v, want %v", log.ops, want)
	}
}

// The RETURN leg of CompleteTask reads and mutates the task inside the unit
// of work, so a fact applied in between cannot be overwritten.
func TestCompleteTask_ReturnLegReadsTheTaskInsideTheUnitOfWork(t *testing.T) {
	f := newTransportFixture(usecases.TransportModeHTTP)
	tk := f.release(t, pickReq("evt-p1", usecases.TransportInput{ContainerID: "TOTE-7", Station: "ST1"}))
	arriveAndClaim(t, f, tk)
	log := &opLog{}
	complete := *f.complete
	complete.Tasks = &spyTasks{TaskRepo: f.tasks, log: log}
	if err := complete.Execute(context.Background(), tk.Id(), "ST1"); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(log.ops, "task.find(outside-uow)") || log.ops[0] != "task.find(in-uow)" {
		t.Fatalf("the task must be read inside the unit of work: %v", log.ops)
	}
}
