package usecases_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// poisonTasks fails every read of one task, as a corrupt row would.
type poisonTasks struct {
	ports.TaskRepo
	poison   shared.TaskId
	onPoison func()
}

func (p poisonTasks) FindById(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	if id == p.poison {
		if p.onPoison != nil {
			p.onPoison()
		}
		return nil, errors.New("poison row: cannot rehydrate")
	}
	return p.TaskRepo.FindById(ctx, id)
}

// seedTwo releases rep1 and rep2 (rep1's command is first in Due order).
func (f *sagaFixture) seedTwo() {
	f.seed()
	m, err := task.NewReplenishmentMove("req-10", "SKU-1", asrsSlot, fwdBin, 24, "NORMAL")
	if err != nil {
		f.t.Fatal(err)
	}
	req := replReq("evt-seed-2", &m, usecases.TransportInput{ContainerID: "TOTE-2", Destination: replDest})
	req.WorkUnitId, req.Ref = "replenish-req-10", "req-10"
	f.release(f.t, req)
}

// Carry 1: one poison row must not starve the rest of RunOnce. The poison
// row comes FIRST in Due order; the second row is still dispatched, the
// poison row is logged at ERROR and pushed into the future (not hot-looped),
// and RunOnce reports the failure without stopping the pass.
func TestDispatchTransport_PoisonRowFirstDoesNotStarveTheRest(t *testing.T) {
	f := newSagaFixture(t)
	f.seedTwo()
	f.dispatch.Tasks = poisonTasks{TaskRepo: f.tasks, poison: "rep1"}

	due, _ := f.commands.Due(context.Background(), f.clock.Now(), 10)
	if len(due) != 2 || due[0].TaskID != "rep1" {
		t.Fatalf("the fixture needs the poison row first in Due order, got %+v", due)
	}
	n, err := f.dispatch.RunOnce(context.Background())
	if err == nil || !strings.Contains(err.Error(), "poison row") {
		t.Fatalf("RunOnce must still report the failed row, got %v", err)
	}
	if n != 1 || f.portCalls != 1 {
		t.Fatalf("the healthy row behind the poison row must be dispatched: processed=%d calls=%d", n, f.portCalls)
	}
	if got := f.task("rep2").Transport().State; got != task.TransportAccepted {
		t.Fatalf("rep2 must be accepted, got %s", got)
	}
	row, _ := f.commands.FindByID(context.Background(), "rep1-attempt-1")
	if row == nil || !row.NextAttemptAt.After(f.clock.Now()) || row.Attempts != 1 {
		t.Fatalf("the poison row must be rescheduled into the future with one attempt counted, got %+v", row)
	}
	if !strings.Contains(f.logs.String(), "level=ERROR") || !strings.Contains(f.logs.String(), "rep1-attempt-1") {
		t.Fatalf("the poison row must be logged at ERROR with its id:\n%s", f.logs.String())
	}
	// Not hot-looped: the very next pass finds nothing due.
	if n, err := f.dispatch.RunOnce(context.Background()); n != 0 || err != nil {
		t.Fatalf("second pass: processed=%d err=%v, want an idle pass", n, err)
	}
}

// A row that stays poison past the attempt deadline is closed FAILED (it
// would otherwise be retried forever); the healthy rows still flow.
func TestDispatchTransport_PoisonRowIsFailedOncePastTheAttemptDeadline(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	f.dispatch.Tasks = poisonTasks{TaskRepo: f.tasks, poison: "rep1"}
	f.clock.Set(atomicEpoch.Add(usecases.DefaultTransportRetryConfig().AttemptDeadline + time.Second))

	if _, err := f.dispatch.RunOnce(context.Background()); err == nil {
		t.Fatal("the failure must be reported")
	}
	f.clock.Set(f.clock.Now().Add(time.Hour))
	if n, _ := f.commands.Due(context.Background(), f.clock.Now(), 10); len(n) != 0 {
		t.Fatalf("a poison row past its deadline must not stay due: %+v", n)
	}
	row, _ := f.commands.FindByID(context.Background(), "rep1-attempt-1")
	if row == nil || f.commands.StatusOf(row.ID) != "FAILED" {
		t.Fatalf("the row must be FAILED, got status %q", f.commands.StatusOf("rep1-attempt-1"))
	}
	if n := len(f.exhausted()); n != 1 {
		t.Fatalf("closing the row FAILED must publish one TaskTransportExhausted, got %d", n)
	}
}

// A cancelled context (shutdown) mid-pass is not a poison row: nothing is
// rescheduled or failed on its account.
func TestDispatchTransport_ShutdownMidPassPoisonsNothing(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	ctx, cancel := context.WithCancel(context.Background())
	f.dispatch.Tasks = poisonTasks{TaskRepo: f.tasks, poison: "rep1", onPoison: cancel}
	_, _ = f.dispatch.RunOnce(ctx)
	row, _ := f.commands.FindByID(context.Background(), "rep1-attempt-1")
	if row == nil || row.Attempts != 0 || f.commands.StatusOf(row.ID) != "PENDING" {
		t.Fatalf("a shutdown must leave the row untouched, got %+v", row)
	}
}

// Carry 3 (M2): a failure AFTER arrival never re-requests the transport: the
// container is already in place. The saga stalls and escalates; the task
// stays claimable (the ruling) and no second REQUEST is enqueued.
func TestApplyTransportFact_FailureAfterArrivalNeverRerequests(t *testing.T) {
	for _, tc := range []struct {
		name   string
		kind   usecases.TransportFactKind
		reason string
		stalls int // the domain refuses a rejection after arrival: a logged skip
	}{
		{"failed, a retryable reason", usecases.TransportFactFailed, "SUBSYSTEM_FAULT", 1},
		{"failed by timeout", usecases.TransportFactFailed, "TIMEOUT", 1},
		{"rejected after arrival is refused by the aggregate", usecases.TransportFactRejected, "CONTAINER_BUSY", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSagaFixture(t)
			f.seed()
			_ = f.fact(usecases.TransportFactAccepted, "rep1-attempt-1", "")
			_ = f.fact(usecases.TransportFactArrived, "rep1-attempt-1", "")
			if err := f.fact(tc.kind, "rep1-attempt-1", tc.reason); err != nil {
				t.Fatal(err)
			}
			if n := len(f.commands.All()); n != 1 {
				t.Fatalf("no new REQUEST after arrival: want the 1 original row, got %d", n)
			}
			tk := f.task("rep1")
			if tk.Transport().Attempt != 1 {
				t.Fatalf("attempt must stay 1, got %d", tk.Transport().Attempt)
			}
			if tk.Status() != task.Pending {
				t.Fatalf("the ruling: the task stays claimable, got %s", tk.Status())
			}
			if ex := f.exhausted(); len(ex) != tc.stalls {
				t.Fatalf("escalations = %d, want %d", len(ex), tc.stalls)
			}
			// The original row was never sent in this test; draining it
			// must not mint or send an attempt-2 request.
			if _, err := f.dispatch.RunOnce(context.Background()); err != nil || len(f.commands.All()) != 1 {
				t.Fatalf("a dispatch pass after the failure must not create a request: rows=%d err=%v", len(f.commands.All()), err)
			}
		})
	}
}
