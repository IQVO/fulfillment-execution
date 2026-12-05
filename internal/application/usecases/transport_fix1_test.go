package usecases_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

func countNamed(names []string, name string) int {
	n := 0
	for _, got := range names {
		if got == name {
			n++
		}
	}
	return n
}

// F1: a REPLENISH to a HANDOFF gets TransportCompleted and no
// ContainerArrivedAtStation; completion alone must release the task.
func TestApplyTransportFact_CompletedWithoutArrivalReleasesAHandoffReplenish(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	if err := f.fact(usecases.TransportFactAccepted, "rep1-attempt-1", ""); err != nil {
		t.Fatal(err)
	}
	if err := f.fact(usecases.TransportFactCompleted, "rep1-attempt-1", ""); err != nil {
		t.Fatal(err)
	}
	tk := f.task("rep1")
	if tk.Status() != task.Pending || !tk.IsAvailable(atomicEpoch) || tk.Transport().State != task.TransportCompleted {
		t.Fatalf("completion must release the task: %s available=%v %+v", tk.Status(), tk.IsAvailable(atomicEpoch), tk.Transport())
	}
	if n := countNamed(publishedNames(f.publisher), "TaskAvailable"); n != 1 {
		t.Fatalf("TaskAvailable exactly once, got %d in %v", n, publishedNames(f.publisher))
	}
	list, _ := f.tasks.FindClaimableByType(context.Background(), task.Replenish, atomicEpoch)
	if len(list) != 1 {
		t.Fatalf("the released task must be claimable")
	}
}

// F1: a station destination (arrival, then completed) announces once only.
func TestApplyTransportFact_ArrivalThenCompletedAnnouncesOnce(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	for _, k := range []usecases.TransportFactKind{usecases.TransportFactAccepted, usecases.TransportFactArrived, usecases.TransportFactCompleted} {
		if err := f.fact(k, "rep1-attempt-1", ""); err != nil {
			t.Fatal(err)
		}
	}
	if n := countNamed(publishedNames(f.publisher), "TaskAvailable"); n != 1 {
		t.Fatalf("TaskAvailable exactly once, got %d", n)
	}
	if f.task("rep1").Status() != task.Pending {
		t.Fatalf("task stays Pending")
	}
}

// F2: the wire destination is the one the producer names, never the bin.
func TestRequestTransport_ReplenishDestinationIsTheInputsNotTheBin(t *testing.T) {
	f := newTransportFixture(usecases.TransportModeHTTP)
	f.release(t, replReq("evt-1", asrsMove(t, "NORMAL"), usecases.TransportInput{ContainerID: "TOTE-1", Destination: "PK1"}))
	got := firstCommand(t, f).Payload
	if got.Destination != "PK1" || got.Destination == fwdBin {
		t.Fatalf("destination must be the input's PK1, got %q", got.Destination)
	}
}

func TestRequestTransport_ReplenishWithoutDestinationIsNotEngaged(t *testing.T) {
	f := newTransportFixture(usecases.TransportModeHTTP)
	tk := f.release(t, replReq("evt-1", asrsMove(t, "NORMAL"), usecases.TransportInput{ContainerID: "TOTE-1"}))
	if n := len(f.commands.All()); n != 0 {
		t.Fatalf("no destination: no request may be built (never the bin code), got %d", n)
	}
	if tk.Status() != task.Pending || tk.Transport().Attempt != 0 {
		t.Fatalf("an unengaged task behaves as today: %s %+v", tk.Status(), tk.Transport())
	}
}

// M1: cancelling during a re-mint backoff retracts the unsent REQUEST.
func TestCancelTransportForTask_DuringBackoffRetractsTheUnsentRequest(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	if err := f.fact(usecases.TransportFactRejected, "rep1-attempt-1", "CONTAINER_BUSY"); err != nil {
		t.Fatal(err)
	}
	cancel := &usecases.CancelTransportForTask{Tasks: f.tasks, Commands: f.commands, Clock: f.clock, UnitOfWork: f.uow, Kicker: f.kicker,
		Config: usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()}}
	if err := cancel.Execute(context.Background(), "rep1"); err != nil {
		t.Fatal(err)
	}
	f.clock.Set(atomicEpoch.Add(time.Hour))
	f.runDispatch()
	if reqs := f.equipment.Requests(); len(reqs) != 0 {
		t.Fatalf("the unsent REQUEST must never reach the port: %+v", reqs)
	}
	if cancels := f.equipment.Cancels(); len(cancels) != 0 {
		t.Fatalf("MFC never saw attempt 2, so nothing to cancel there: %+v", cancels)
	}
	for _, c := range f.commands.All() {
		if c.ID == "rep1-attempt-2" && f.commands.StatusOf(c.ID) == "PENDING" {
			t.Fatalf("the retracted row must be closed")
		}
	}
	if st := f.task("rep1").Transport().State; st.Active() {
		t.Fatalf("a retracted transport is no longer in flight, got %s", st)
	}
}

// M3 (ruling): the retry budget is PER LEG. A pick leg that burned all 3
// attempts then completed leaves the RETURN its own 3; ids keep growing.
func TestTransport_ReturnLegGetsItsOwnAttemptBudget(t *testing.T) {
	f := newSagaFixture(t)
	tk := f.release(t, pickReq("evt-p1", usecases.TransportInput{ContainerID: "TOTE-7", Station: "ST1"}))
	id := string(tk.Id())
	for n := 1; n <= 2; n++ {
		if err := f.fact(usecases.TransportFactRejected, fmt.Sprintf("%s-attempt-%d", id, n), "CONTAINER_BUSY"); err != nil {
			t.Fatal(err)
		}
	}
	arriveAndClaim(t, f.transportFixture, tk) // attempt 3 accepted and arrived
	if err := f.complete.Execute(context.Background(), tk.Id(), "ST1"); err != nil {
		t.Fatalf("complete: %v", err)
	}
	if got := f.task(id).Transport(); got.Attempt != 4 || got.State != task.TransportRequested {
		t.Fatalf("RETURN is attempt 4: %+v", got)
	}
	for n := 4; n <= 5; n++ {
		if err := f.fact(usecases.TransportFactRejected, fmt.Sprintf("%s-attempt-%d", id, n), "CONTAINER_BUSY"); err != nil {
			t.Fatal(err)
		}
		if got := f.task(id).Transport(); got.Attempt != n+1 || got.State != task.TransportRequested {
			t.Fatalf("after refusal %d the RETURN re-mints attempt %d: %+v", n, n+1, got)
		}
	}
	if len(f.exhausted()) != 0 {
		t.Fatalf("the RETURN still has budget")
	}
	if err := f.fact(usecases.TransportFactRejected, id+"-attempt-6", "CONTAINER_BUSY"); err != nil {
		t.Fatal(err)
	}
	ex := f.exhausted()
	if len(ex) != 1 || ex[0].Attempts != 6 || ex[0].LastTransportRequestId != id+"-attempt-6" {
		t.Fatalf("the third RETURN refusal stalls and escalates once: %+v", ex)
	}
}

// M4: a re-minted attempt's same-key window runs from ITS OWN CreatedAt.
func TestDispatchTransport_ReminedAttemptWindowRunsFromItsOwnCreatedAt(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	if err := f.fact(usecases.TransportFactRejected, "rep1-attempt-1", "CONTAINER_BUSY"); err != nil {
		t.Fatal(err)
	}
	created := atomicEpoch.Add(30 * time.Second) // attempt 2 due and created
	unavailable := func() { f.equipment.Script(ports.TransportAnswer{}, ports.ErrTransportUnavailable) }

	f.clock.Set(created)
	unavailable()
	f.runDispatch() // try 1 of attempt 2, rescheduled
	f.clock.Set(created.Add(299 * time.Second))
	unavailable()
	f.runDispatch()
	if tr := f.task("rep1").Transport(); tr.Attempt != 2 || tr.State != task.TransportRequested {
		t.Fatalf("+299 s: still attempt 2, same key: %+v", tr)
	}
	f.clock.Set(created.Add(301 * time.Second))
	unavailable()
	f.runDispatch()
	if tr := f.task("rep1").Transport(); tr.Attempt != 3 || tr.State != task.TransportRequested {
		t.Fatalf("+301 s: attempt 2 is spent and attempt 3 minted: %+v", tr)
	}
	for _, r := range f.equipment.Requests() {
		if r.RequestID == "rep1-attempt-2" && r.IdempotencyKey != "rep1-attempt-2" {
			t.Fatalf("attempt 2 retried under its own key: %+v", r)
		}
	}
}
