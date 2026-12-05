package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// outOfScopePoison fails the dispatcher's pre-call read (outside a unit of
// work) for one task, as a flaky/corrupt read would; the in-UoW read works.
type outOfScopePoison struct {
	ports.TaskRepo
	poison shared.TaskId
}

func (p outOfScopePoison) FindById(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	if id == p.poison && !inScope(ctx) {
		return nil, errors.New("poison row: cannot rehydrate")
	}
	return p.TaskRepo.FindById(ctx, id)
}

func quarantinedPastDeadline(t *testing.T) *sagaFixture {
	f := newSagaFixture(t)
	f.seed()
	f.dispatch.Tasks = outOfScopePoison{TaskRepo: f.tasks, poison: "rep1"}
	f.clock.Set(atomicEpoch.Add(usecases.DefaultTransportRetryConfig().AttemptDeadline + time.Second))
	if _, err := f.dispatch.RunOnce(context.Background()); err == nil {
		t.Fatal("poison must be reported")
	}
	return f
}

// P5b-R6: closing a REQUEST row FAILED by quarantine publishes
// TaskTransportExhausted in the same unit of work, exactly once.
func TestQuarantine_PastDeadlinePublishesExhaustedOnce(t *testing.T) {
	f := quarantinedPastDeadline(t)
	if f.commands.StatusOf("rep1-attempt-1") != "FAILED" {
		t.Fatalf("row status %q", f.commands.StatusOf("rep1-attempt-1"))
	}
	ex := f.exhausted()
	if len(ex) != 1 || ex[0].Reason != "DISPATCH_FAILED" || ex[0].LastTransportRequestId != "rep1-attempt-1" || ex[0].Attempts != 1 {
		t.Fatalf("want exactly one DISPATCH_FAILED exhaustion for rep1-attempt-1, got %+v", ex)
	}
	if tk := f.task("rep1"); tk.Status() != task.AwaitingContainer || tk.Transport().State != task.TransportFailed {
		t.Fatalf("task must wait, transport Failed: %s / %s", tk.Status(), tk.Transport().State)
	}
}

// Exactly once: a late MFC fact for the same id, and further passes, never publish again.
func TestQuarantine_ThenLateFactsAndPassesPublishNothingMore(t *testing.T) {
	f := quarantinedPastDeadline(t)
	_ = f.fact(usecases.TransportFactFailed, "rep1-attempt-1", "SUBSYSTEM_FAULT")
	_ = f.fact(usecases.TransportFactRejected, "rep1-attempt-1", "CONTAINER_BUSY")
	f.clock.Set(f.clock.Now().Add(time.Hour))
	_, _ = f.dispatch.RunOnce(context.Background())
	if n := len(f.exhausted()); n != 1 {
		t.Fatalf("exactly one exhaustion, got %d", n)
	}
	if n := len(f.commands.All()); n != 1 {
		t.Fatalf("no new request row after the stall, got %d", n)
	}
}

// Reverse order: the saga stalled first (TransportFailed fact, row DONE); a
// quarantine pass can then never see that row, so no second event.
func TestQuarantine_AfterSagaStallPublishesNothingMore(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	_ = f.fact(usecases.TransportFactRejected, "rep1-attempt-1", "DESTINATION_UNREACHABLE")
	n0 := len(f.exhausted())
	if n0 != 1 {
		t.Fatalf("setup: the saga must have stalled once, got %d", n0)
	}
	f.dispatch.Tasks = outOfScopePoison{TaskRepo: f.tasks, poison: "rep1"}
	f.clock.Set(atomicEpoch.Add(time.Hour))
	_, _ = f.dispatch.RunOnce(context.Background())
	if len(f.exhausted()) != n0 {
		t.Fatalf("saga + quarantine published twice: %d -> %d", n0, len(f.exhausted()))
	}
}

// An unreadable task (the usual poison) still escalates, from the row alone, in the same unit of work.
func TestQuarantine_UnreadableTaskStillEscalatesFromTheRow(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	f.dispatch.Tasks = poisonTasks{TaskRepo: f.tasks, poison: "rep1"}
	f.clock.Set(atomicEpoch.Add(usecases.DefaultTransportRetryConfig().AttemptDeadline + time.Second))
	_, _ = f.dispatch.RunOnce(context.Background())
	ex := f.exhausted()
	if s := f.commands.StatusOf("rep1-attempt-1"); s != "FAILED" || len(ex) != 1 || ex[0].Reason != "DISPATCH_FAILED" || ex[0].ContainerId != "TOTE-1" || ex[0].Attempts != 1 {
		t.Fatalf("status %s exhausted %+v", s, ex)
	}
}
