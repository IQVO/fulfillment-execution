package usecases_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// scopedProcessed records whether MarkProcessed ran inside the unit of work
// (the inbox claim must share the task mutation's scope).
type scopedProcessed struct {
	*memory.ProcessedEventsRepo
	inScope []bool
}

func (p *scopedProcessed) MarkProcessed(ctx context.Context, id string) (bool, error) {
	p.inScope = append(p.inScope, inScope(ctx))
	return p.ProcessedEventsRepo.MarkProcessed(ctx, id)
}

type sagaFixture struct {
	*transportFixture
	equipment *memory.EquipmentCommands
	processed *scopedProcessed
	facts     *usecases.ApplyTransportFact
	dispatch  *usecases.DispatchTransport
	logs      *bytes.Buffer
	seq       int
	t         *testing.T
	portCalls int
}

func newSagaFixture(t *testing.T) *sagaFixture {
	t.Helper()
	base := newTransportFixture(usecases.TransportModeHTTP)
	f := &sagaFixture{transportFixture: base, equipment: memory.NewEquipmentCommands(),
		processed: &scopedProcessed{ProcessedEventsRepo: memory.NewProcessedEventsRepo()}, logs: &bytes.Buffer{}, t: t}
	cfg := usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()}
	logger := slog.New(slog.NewTextHandler(f.logs, nil))
	f.facts = &usecases.ApplyTransportFact{Tasks: f.tasks, Processed: f.processed, Commands: f.commands, Publisher: f.publisher,
		Clock: f.clock, Config: cfg, Kicker: f.kicker, UnitOfWork: f.uow, Logger: logger}
	f.dispatch = &usecases.DispatchTransport{Tasks: f.tasks, Commands: f.commands, Equipment: f.equipment, Publisher: f.publisher,
		Clock: f.clock, Config: cfg, Kicker: f.kicker, UnitOfWork: f.uow, Logger: logger, BatchSize: 10}
	f.equipment.OnCall = func(ctx context.Context) {
		f.portCalls++
		if inScope(ctx) {
			t.Errorf("the equipment port was called inside a unit of work")
		}
	}
	return f
}

// seed releases a REPLENISH task from the AS/RS (container TOTE-1): task
// rep1, attempt 1 enqueued, AwaitingContainer.
func (f *sagaFixture) seed() *task.Task {
	return f.release(f.t, replReq("evt-seed", asrsMove(f.t, "NORMAL"), usecases.TransportInput{ContainerID: "TOTE-1", Destination: replDest}))
}

func (f *sagaFixture) fact(kind usecases.TransportFactKind, requestID, reason string) error {
	f.seq++
	return f.facts.Execute(context.Background(), usecases.TransportFact{EventID: fmt.Sprintf("ce-%d", f.seq), Kind: kind,
		RequestID: requestID, OrderID: "to-" + requestID, Reason: reason, At: f.clock.Now()})
}

func (f *sagaFixture) task(id string) *task.Task {
	f.t.Helper()
	tk, err := f.tasks.FindById(context.Background(), shared.TaskId(id))
	if err != nil || tk == nil {
		f.t.Fatalf("task %s: %v %v", id, tk, err)
	}
	return tk
}

func (f *sagaFixture) runDispatch() int {
	f.t.Helper()
	n, err := f.dispatch.RunOnce(context.Background())
	if err != nil {
		f.t.Fatalf("RunOnce: %v", err)
	}
	return n
}

func (f *sagaFixture) exhausted() []shared.TaskTransportExhausted {
	var out []shared.TaskTransportExhausted
	for _, e := range f.publisher.Events() {
		if ev, ok := e.(shared.TaskTransportExhausted); ok {
			out = append(out, ev)
		}
	}
	return out
}

// ---- fact application (rule 3) ----

func TestApplyTransportFact_AcceptedStampsOrderIdInTheInboxScope(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	if err := f.fact(usecases.TransportFactAccepted, "rep1-attempt-1", ""); err != nil {
		t.Fatal(err)
	}
	tr := f.task("rep1").Transport()
	if tr.State != task.TransportAccepted || tr.OrderID != "to-rep1-attempt-1" {
		t.Fatalf("accepted must stamp the order id, got %+v", tr)
	}
	if len(f.processed.inScope) != 1 || !f.processed.inScope[0] {
		t.Fatalf("the inbox claim must run inside the unit of work, got %v", f.processed.inScope)
	}
}

func TestApplyTransportFact_RedeliveryAppliesOnce(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	ev := usecases.TransportFact{EventID: "ce-dup", Kind: usecases.TransportFactRejected, RequestID: "rep1-attempt-1", Reason: "CONTAINER_BUSY"}
	for i := 0; i < 2; i++ {
		if err := f.facts.Execute(context.Background(), ev); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(f.commands.All()); n != 2 {
		t.Fatalf("one redelivered rejection must mint exactly one new attempt (2 rows), got %d", n)
	}
}

func TestApplyTransportFact_FailedSaveReleasesTheClaimSoRedeliveryReapplies(t *testing.T) {
	tasks := newErrTaskRepo()
	f := newSagaFixture(t)
	f.seed()
	f.facts.Tasks = tasks
	for _, tk := range []*task.Task{f.task("rep1")} {
		_ = tasks.Save(context.Background(), tk)
	}
	f.facts.UnitOfWork = nil
	tasks.failSave = true
	ev := usecases.TransportFact{EventID: "ce-1", Kind: usecases.TransportFactAccepted, RequestID: "rep1-attempt-1", OrderID: "to-1"}
	if err := f.facts.Execute(context.Background(), ev); err == nil {
		t.Fatal("a failed save must surface as an error")
	}
	tasks.failSave = false
	if err := f.facts.Execute(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	if got, _ := tasks.FindById(context.Background(), "rep1"); got.Transport().State != task.TransportAccepted {
		t.Fatalf("the redelivery must re-apply, got %+v", got.Transport())
	}
}

func TestApplyTransportFact_ArrivalReleasesAwaitingContainerAndAnnouncesTheTask(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	if err := f.fact(usecases.TransportFactArrived, "rep1-attempt-1", ""); err != nil {
		t.Fatal(err)
	}
	tk := f.task("rep1")
	if tk.Status() != task.Pending || tk.Transport().State != task.TransportArrivedAtStation {
		t.Fatalf("arrival must release the task: %s %+v", tk.Status(), tk.Transport())
	}
	names := publishedNames(f.publisher)
	if names[len(names)-1] != "TaskAvailable" {
		t.Fatalf("the released task enters the pool: TaskAvailable expected last, got %v", names)
	}
	list, _ := f.tasks.FindClaimableByType(context.Background(), task.Replenish, atomicEpoch)
	if len(list) != 1 {
		t.Fatalf("the released task must be claimable")
	}
}

func TestApplyTransportFact_ArrivalBeforeAcceptedThenLateAcceptedStampsOrder(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	_ = f.fact(usecases.TransportFactArrived, "rep1-attempt-1", "")
	_ = f.fact(usecases.TransportFactAccepted, "rep1-attempt-1", "")
	tr := f.task("rep1").Transport()
	if tr.State != task.TransportArrivedAtStation || tr.OrderID == "" {
		t.Fatalf("a late accept stamps the order id and keeps the arrival, got %+v", tr)
	}
	_ = f.fact(usecases.TransportFactCompleted, "rep1-attempt-1", "")
	if f.task("rep1").Transport().State != task.TransportCompleted {
		t.Fatalf("completed must close the saga")
	}
}

// Rule 3: the skip taxonomy — every kind of fact this service has no use
// for is a logged skip returning nil, never an error, never a DLQ.
func TestApplyTransportFact_SkipTaxonomy(t *testing.T) {
	cases := []struct {
		name, reqID, reason string
		kind                usecases.TransportFactKind
		prep                func(*sagaFixture)
	}{
		{"unparseable id", "garbage", "unparseable_request_id", usecases.TransportFactAccepted, nil},
		{"attempt not a number", "rep1-attempt-x", "unparseable_request_id", usecases.TransportFactAccepted, nil},
		{"unknown task", "nope-attempt-1", "unknown_task", usecases.TransportFactAccepted, nil},
		{"past attempt", "rep1-attempt-1", "past_attempt", usecases.TransportFactCompleted, func(f *sagaFixture) {
			_ = f.fact(usecases.TransportFactRejected, "rep1-attempt-1", "CONTAINER_BUSY")
		}},
		{"future attempt", "rep1-attempt-9", "future_attempt", usecases.TransportFactAccepted, nil},
		{"foreign task without transport", "other-attempt-1", "no_transport", usecases.TransportFactAccepted, func(f *sagaFixture) {
			plain := task.New("other", task.Pick, shared.NewCPT(atomicEpoch.Add(time.Hour)), "o", shared.NewCapabilitySet("pick"), false, false)
			_ = f.tasks.Save(context.Background(), plain)
		}},
		{"state conflict (completed before accepted)", "rep1-attempt-1", "state_conflict", usecases.TransportFactCompleted, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newSagaFixture(t)
			f.seed()
			if c.prep != nil {
				c.prep(f)
			}
			before, _ := f.tasks.FindById(context.Background(), "rep1")
			rowsBefore := len(f.commands.All())
			if err := f.fact(c.kind, c.reqID, c.reason); err != nil {
				t.Fatalf("a skip must return nil, got %v", err)
			}
			after, _ := f.tasks.FindById(context.Background(), "rep1")
			if after.Transport() != before.Transport() || len(f.commands.All()) != rowsBefore {
				t.Fatalf("a skip changes nothing")
			}
			if !strings.Contains(f.logs.String(), "reason="+c.reason) {
				t.Fatalf("the skip must be logged with reason=%s, logs:\n%s", c.reason, f.logs.String())
			}
		})
	}
}

// ---- the retry saga (rule 4) ----

func TestApplyTransportFact_RejectedMintsNewAttemptWithNewIdAndKey(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	if err := f.fact(usecases.TransportFactRejected, "rep1-attempt-1", "CONTAINER_BUSY"); err != nil {
		t.Fatal(err)
	}
	cmds := f.commands.All()
	if len(cmds) != 2 {
		t.Fatalf("a second attempt must be enqueued, got %d rows", len(cmds))
	}
	assertAttemptTwoCommand(t, cmds[1])
	if f.commands.StatusOf("rep1-attempt-1") != memory.StatusDone {
		t.Fatalf("the rejected attempt's row is closed")
	}
	tk := f.task("rep1")
	if tk.Status() != task.AwaitingContainer || tk.Transport().Attempt != 2 || tk.Transport().State != task.TransportRequested {
		t.Fatalf("task: %s %+v", tk.Status(), tk.Transport())
	}
}

func TestApplyTransportFact_TransportFailedPolicy(t *testing.T) {
	cases := []struct {
		reason string
		rows   int
		stall  bool
	}{{"SUBSYSTEM_FAULT", 2, false}, {"TIMEOUT", 2, false}, {"CLARIFICATION", 1, true}, {"CANCELLED", 1, false}, {"SURPRISE", 1, true}}
	for _, c := range cases {
		f := newSagaFixture(t)
		f.seed()
		_ = f.fact(usecases.TransportFactAccepted, "rep1-attempt-1", "")
		if err := f.fact(usecases.TransportFactFailed, "rep1-attempt-1", c.reason); err != nil {
			t.Fatal(err)
		}
		if len(f.commands.All()) != c.rows || (len(f.exhausted()) == 1) != c.stall {
			t.Errorf("%s: rows=%d exhausted=%d, want rows=%d stall=%v", c.reason, len(f.commands.All()), len(f.exhausted()), c.rows, c.stall)
		}
	}
	f := newSagaFixture(t)
	f.seed()
	_ = f.fact(usecases.TransportFactAccepted, "rep1-attempt-1", "")
	_ = f.fact(usecases.TransportFactFailed, "rep1-attempt-1", "SURPRISE")
	if !strings.Contains(f.logs.String(), "level=ERROR") {
		t.Fatalf("an unknown code stalls AND logs at ERROR:\n%s", f.logs.String())
	}
}

// Rule 5: exhaustion publishes the fact, stalls, never becomes claimable.
func TestApplyTransportFact_ThirdRejectionStallsAndPublishesExhaustion(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	for attempt := 1; attempt <= 3; attempt++ {
		f.clock.Set(atomicEpoch.Add(time.Duration(attempt) * time.Hour))
		if err := f.fact(usecases.TransportFactRejected, fmt.Sprintf("rep1-attempt-%d", attempt), "CONTAINER_BUSY"); err != nil {
			t.Fatal(err)
		}
	}
	ex := f.exhausted()
	if len(ex) != 1 {
		t.Fatalf("exactly one TaskTransportExhausted expected, got %d", len(ex))
	}
	assertExhaustionFact(t, ex[0])
	if n := len(f.commands.All()); n != 3 {
		t.Fatalf("no fourth attempt: 3 rows, got %d", n)
	}
	tk := f.task("rep1")
	if tk.Status() != task.AwaitingContainer || tk.Transport().State != task.TransportRejected || tk.Transport().Refusal != "CONTAINER_BUSY" {
		t.Fatalf("a stalled task keeps waiting, with the refusal recorded: %s %+v", tk.Status(), tk.Transport())
	}
	if list, _ := f.tasks.FindClaimableByType(context.Background(), task.Replenish, atomicEpoch.Add(24*time.Hour)); len(list) != 0 {
		t.Fatalf("a stalled task must never be claimable without its container")
	}
}

func TestApplyTransportFact_DestinationUnreachableStallsAtOnce(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	_ = f.fact(usecases.TransportFactRejected, "rep1-attempt-1", "DESTINATION_UNREACHABLE")
	if len(f.commands.All()) != 1 || len(f.exhausted()) != 1 || f.exhausted()[0].Attempts != 1 {
		t.Fatalf("no retry for a wiring fault: rows=%d exhausted=%d", len(f.commands.All()), len(f.exhausted()))
	}
}

// ---- the dispatcher (rule 1/4, D10) ----

func TestDispatchTransport_SendsExactRequestOutsideTheUnitOfWorkAndAppliesAcceptance(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	if n := f.runDispatch(); n != 1 {
		t.Fatalf("one command dispatched, got %d", n)
	}
	reqs := f.equipment.Requests()
	if len(reqs) != 1 || reqs[0] != f.commands.All()[0].Payload || f.portCalls != 1 {
		t.Fatalf("the exact queued payload must reach the port once: %+v", reqs)
	}
	if tr := f.task("rep1").Transport(); tr.State != task.TransportAccepted || tr.OrderID == "" {
		t.Fatalf("the answer is applied in a second unit of work: %+v", tr)
	}
	if f.commands.StatusOf("rep1-attempt-1") != memory.StatusDone {
		t.Fatalf("the row is done")
	}
	if f.runDispatch() != 0 {
		t.Fatalf("nothing is due again")
	}
}

func TestDispatchTransport_TransientRetriesSameIdAndKeyThenAccepts(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	f.equipment.Script(ports.TransportAnswer{}, fmt.Errorf("503: %w", ports.ErrTransportUnavailable))
	f.runDispatch()
	row, _ := f.commands.FindByID(context.Background(), "rep1-attempt-1")
	if row.Attempts != 1 || !row.NextAttemptAt.Equal(atomicEpoch.Add(time.Second)) || !row.CreatedAt.Equal(atomicEpoch) {
		t.Fatalf("rescheduled in 1s, deadline start untouched: %+v", row)
	}
	f.clock.Set(atomicEpoch.Add(time.Second))
	f.runDispatch()
	reqs := f.equipment.Requests()
	if len(reqs) != 2 || reqs[0] != reqs[1] {
		t.Fatalf("the retry must be byte-identical (same id AND same key): %+v", reqs)
	}
	if f.task("rep1").Transport().State != task.TransportAccepted {
		t.Fatalf("accepted on the retry")
	}
}

// Carry (Task 2 review): the 300s attempt deadline is read from the
// PERSISTED row, so a freshly started dispatcher (a restart: no state of its
// own) still spends the attempt on time.
func TestDispatchTransport_DeadlineComesFromThePersistedRowAcrossRestart(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	f.equipment.Script(ports.TransportAnswer{}, ports.ErrTransportUnavailable)
	f.runDispatch() // try 1 at t0, rescheduled
	f.clock.Set(atomicEpoch.Add(301 * time.Second))

	restarted := *f.dispatch // a brand-new dispatcher value: nothing carried over in memory
	f.dispatch = &restarted
	f.equipment.Script(ports.TransportAnswer{}, ports.ErrTransportUnavailable)
	f.runDispatch()

	cmds := f.commands.All()
	if len(cmds) != 2 || cmds[1].ID != "rep1-attempt-2" {
		t.Fatalf("the spent attempt must mint attempt 2, rows: %+v", cmds)
	}
	if !cmds[1].NextAttemptAt.Equal(atomicEpoch.Add(301*time.Second + 30*time.Second)) {
		t.Fatalf("attempt 2 backs off 30s from now: %+v", cmds[1])
	}
	if tr := f.task("rep1").Transport(); tr.Attempt != 2 || tr.State != task.TransportRequested {
		t.Fatalf("task on attempt 2: %+v", tr)
	}
}

// P4-R21: a 422 ends the attempt; the next one goes out under a NEW id and
// key, and the refused id is never sent again.
func TestDispatchTransport_OutcomeRefusalMintsNewIdOnTheWireAndFinalNeverRetries(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	f.equipment.Script(ports.TransportAnswer{}, ports.TransportRefusedOutcomeError{Reason: "UNKNOWN_CONTAINER"})
	f.equipment.Script(ports.TransportAnswer{}, ports.TransportRefusedFinalError{Code: "transport-request-expired"})
	f.runDispatch()
	f.clock.Set(atomicEpoch.Add(30 * time.Second))
	f.runDispatch()
	f.clock.Set(atomicEpoch.Add(time.Hour))
	f.runDispatch()

	reqs := f.equipment.Requests()
	if len(reqs) != 2 || reqs[0].RequestID != "rep1-attempt-1" || reqs[1].RequestID != "rep1-attempt-2" ||
		reqs[1].IdempotencyKey != "rep1-attempt-2" || reqs[0].IdempotencyKey == reqs[1].IdempotencyKey {
		t.Fatalf("exact ids on the wire: %+v", reqs)
	}
	ex := f.exhausted()
	if len(ex) != 1 || ex[0].Reason != "TRANSPORT_REQUEST_EXPIRED" || ex[0].LastTransportRequestId != "rep1-attempt-2" {
		t.Fatalf("a 410 stalls at once: %+v", ex)
	}
}

// Rule 3: the sync 422 and the TransportRejected fact are ONE code path.
func TestRejection_SynchronousAnswerAndFactAreTheSameOutcome(t *testing.T) {
	syncF := newSagaFixture(t)
	syncF.seed()
	syncF.equipment.Script(ports.TransportAnswer{}, ports.TransportRefusedOutcomeError{Reason: "CONTAINER_BUSY"})
	syncF.runDispatch()

	factF := newSagaFixture(t)
	factF.seed()
	_ = factF.fact(usecases.TransportFactRejected, "rep1-attempt-1", "CONTAINER_BUSY")

	if got, want := syncF.commands.All(), factF.commands.All(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("command rows differ:\n sync %+v\n fact %+v", got, want)
	}
	if syncF.task("rep1").Transport() != factF.task("rep1").Transport() || syncF.task("rep1").Status() != factF.task("rep1").Status() {
		t.Fatalf("task state differs: %+v vs %+v", syncF.task("rep1").Transport(), factF.task("rep1").Transport())
	}
}

func TestDispatchTransport_FactBeatingTheAnswerLeavesNoDoubleAttempt(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	f.equipment.Script(ports.TransportAnswer{}, ports.TransportRefusedOutcomeError{Reason: "CONTAINER_BUSY"})
	f.equipment.OnCall = func(ctx context.Context) {
		// MFC's asynchronous TransportRejected lands while the call is in flight.
		_ = f.fact(usecases.TransportFactRejected, "rep1-attempt-1", "CONTAINER_BUSY")
	}
	f.runDispatch()
	if n := len(f.commands.All()); n != 2 {
		t.Fatalf("the rejection counts once however it arrives: 2 rows, got %d", n)
	}
	if f.task("rep1").Transport().Attempt != 2 {
		t.Fatalf("attempt 2 only")
	}
}

// ---- cancellation (rule 6) ----

func TestCancelTransportForTask_EnqueuesCancelUnderANewKeyOnce(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	cancel := &usecases.CancelTransportForTask{Tasks: f.tasks, Commands: f.commands, Clock: f.clock, Kicker: f.kicker, UnitOfWork: f.uow,
		Config: usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()}}
	for i := 0; i < 2; i++ {
		if err := cancel.Execute(context.Background(), "rep1"); err != nil {
			t.Fatal(err)
		}
	}
	cmds := f.commands.All()
	if len(cmds) != 2 || cmds[1].Kind != ports.TransportCommandCancel || cmds[1].ID != "cancel-rep1-attempt-1" ||
		cmds[1].IdempotencyKey != "cancel-rep1-attempt-1" || cmds[1].Payload.RequestID != "rep1-attempt-1" {
		t.Fatalf("one CANCEL under key cancel-<request id>: %+v", cmds)
	}
	f.runDispatch()
	f.runDispatch()
	if c := f.equipment.Cancels(); len(c) != 1 || c[0].RequestID != "rep1-attempt-1" || c[0].Key != "cancel-rep1-attempt-1" {
		t.Fatalf("the cancel reaches the port once: %+v", c)
	}
	if f.commands.StatusOf("cancel-rep1-attempt-1") != memory.StatusDone {
		t.Fatalf("a cancel answer closes the row")
	}
}

func TestDispatchTransport_CancelRefusalIsAnAnswerAndTransientRetries(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	cancel := &usecases.CancelTransportForTask{Tasks: f.tasks, Commands: f.commands, Clock: f.clock, UnitOfWork: f.uow,
		Config: usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()}}
	_ = cancel.Execute(context.Background(), "rep1")
	f.equipment.ScriptCancel(ports.ErrTransportUnavailable)
	f.runDispatch() // request row dispatches too; cancel row transient -> rescheduled
	row, _ := f.commands.FindByID(context.Background(), "cancel-rep1-attempt-1")
	if f.commands.StatusOf(row.ID) != memory.StatusPending || row.Attempts != 1 {
		t.Fatalf("a transient cancel failure retries: %+v", row)
	}
	f.equipment.ScriptCancel(ports.TransportRefusedFinalError{Code: "idempotency-key-reused"})
	f.clock.Set(atomicEpoch.Add(5 * time.Second))
	f.runDispatch()
	if f.commands.StatusOf(row.ID) != memory.StatusDone {
		t.Fatalf("a refused cancel is an answer, not a failure")
	}
	if f.task("rep1").Transport().State == task.TransportFailed {
		t.Fatalf("facts stay authoritative: a cancel answer never marks the task Failed")
	}
}

func TestCancelTransportForTask_NoActiveTransportIsANoop(t *testing.T) {
	f := newSagaFixture(t)
	f.seed()
	_ = f.fact(usecases.TransportFactRejected, "rep1-attempt-1", "DESTINATION_UNREACHABLE")
	cancel := &usecases.CancelTransportForTask{Tasks: f.tasks, Commands: f.commands, Clock: f.clock,
		Config: usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()}}
	if err := cancel.Execute(context.Background(), "rep1"); err != nil {
		t.Fatal(err)
	}
	if err := cancel.Execute(context.Background(), "ghost"); !errors.Is(err, usecases.ErrTaskNotFound) {
		t.Fatalf("an unknown task is ErrTaskNotFound, got %v", err)
	}
	if len(f.commands.All()) != 1 {
		t.Fatalf("nothing to cancel: no CANCEL row")
	}
}

func assertAttemptTwoCommand(t *testing.T, n ports.TransportCommand) {
	t.Helper()
	if n.ID != "rep1-attempt-2" || n.Payload.RequestID != "rep1-attempt-2" || n.IdempotencyKey != "rep1-attempt-2" || n.Payload.IdempotencyKey != "rep1-attempt-2" {
		t.Fatalf("the next attempt carries a NEW id and a NEW key: %+v", n)
	}
	if !n.NextAttemptAt.Equal(atomicEpoch.Add(30*time.Second)) || !n.CreatedAt.Equal(atomicEpoch.Add(30*time.Second)) {
		t.Fatalf("backoff 30s, deadline clock starting when first due: %+v", n)
	}
	if n.Payload.ContainerID != "TOTE-1" || n.Payload.Source != asrsLogical || n.Payload.Destination != replDest || n.Payload.Purpose != "REPLENISH" {
		t.Fatalf("the route is copied from the previous attempt: %+v", n.Payload)
	}
}

func assertExhaustionFact(t *testing.T, e shared.TaskTransportExhausted) {
	t.Helper()
	if e.TaskId != "rep1" || e.OrderRef != "replenish-req-9" || e.ContainerId != "TOTE-1" || e.Attempts != 3 ||
		e.LastTransportRequestId != "rep1-attempt-3" || e.Reason != "CONTAINER_BUSY" || e.Detail == "" ||
		!e.OccurredAt().Equal(atomicEpoch.Add(3*time.Hour)) {
		t.Fatalf("exhaustion fact mismatch: %+v", e)
	}
}
