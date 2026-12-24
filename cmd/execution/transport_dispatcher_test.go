package main

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// fakePass records its passes and lets a test script each one.
type fakePass struct {
	calls  atomic.Int32
	onPass func(n int32) (int, error)
}

func (p *fakePass) RunOnce(context.Context) (int, error) {
	n := p.calls.Add(1)
	if p.onPass == nil {
		return 0, nil
	}
	return p.onPass(n)
}

func startLoop(t *testing.T, pass transportPass, kick <-chan struct{}, poll time.Duration) (stop context.CancelFunc, done <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	d := make(chan struct{})
	go runTransportDispatcher(ctx, d, pass, kick, poll, quietLogger())
	t.Cleanup(func() { cancel(); <-d })
	return cancel, d
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// RED criterion 1: a due row stays PENDING until the loop exists. The loop
// drives the REAL use case over the memory doubles: a due REQUEST row is
// sent to the port and closed DONE, with no kick and no waiting for a poll
// beyond the 200 ms interval.
func TestRunTransportDispatcher_ADueRowIsDispatched(t *testing.T) {
	f := newDispatchFixture(t)
	stop, done := startLoop(t, f.dispatch, newTransportKick().wake(), 20*time.Millisecond)
	_ = done
	eventually(t, "the due row to be closed DONE", func() bool { return f.commands.StatusOf("t1-attempt-1") == memory.StatusDone })
	stop()
	if got := f.equipment.Requests(); len(got) != 1 || got[0].RequestID != "t1-attempt-1" {
		t.Fatalf("the port must have received the request once, got %+v", got)
	}
}

// The port is called while NO unit of work is open (MFC D19: never a REST
// call inside a transaction), and the answer is applied inside a second one.
func TestRunTransportDispatcher_PortIsCalledOutsideAnyUnitOfWork(t *testing.T) {
	f := newDispatchFixture(t)
	f.equipment.OnCall = func(ctx context.Context) {
		if ctx.Value(uowKey{}) != nil {
			t.Error("the port was called inside a unit of work")
		}
	}
	startLoop(t, f.dispatch, newTransportKick().wake(), 20*time.Millisecond)
	eventually(t, "dispatch", func() bool { return f.commands.StatusOf("t1-attempt-1") == memory.StatusDone })
	if f.uow.entered.Load() == 0 {
		t.Fatal("the answer must be applied inside a unit of work")
	}
	tk, _ := f.tasks.FindById(context.Background(), "t1")
	if tk.Transport().State != task.TransportAccepted {
		t.Fatalf("acceptance must be applied, got %+v", tk.Transport())
	}
}

// The after-commit kick wakes the loop long before the poll would.
func TestRunTransportDispatcher_AKickWakesTheLoopBeforeThePoll(t *testing.T) {
	k := newTransportKick()
	p := &fakePass{}
	startLoop(t, p, k.wake(), time.Hour)
	eventually(t, "the first pass at start", func() bool { return p.calls.Load() == 1 })
	k.Kick()
	eventually(t, "a second pass from the kick alone", func() bool { return p.calls.Load() == 2 })
}

// A save that lands mid-drain (a kick while RunOnce is running) is not lost:
// the one-slot buffer keeps it and the next pass starts at once.
func TestRunTransportDispatcher_AKickDuringAPassIsNotLost(t *testing.T) {
	k := newTransportKick()
	inPass, release := make(chan struct{}), make(chan struct{})
	p := &fakePass{onPass: func(n int32) (int, error) {
		if n == 1 {
			close(inPass)
			<-release
		}
		return 0, nil
	}}
	startLoop(t, p, k.wake(), time.Hour)
	<-inPass
	k.Kick()
	k.Kick() // coalesces with the first
	close(release)
	eventually(t, "the pass the mid-drain kick asked for", func() bool { return p.calls.Load() >= 2 })
	time.Sleep(50 * time.Millisecond)
	if n := p.calls.Load(); n != 2 {
		t.Fatalf("two kicks during one pass must coalesce into ONE extra pass, got %d passes", n)
	}
}

// A sender must never block, whatever the consumer is doing.
func TestTransportKick_NeverBlocksTheSender(t *testing.T) {
	k := newTransportKick()
	done := make(chan struct{})
	go func() {
		for i := 0; i < 10_000; i++ {
			k.Kick()
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Kick blocked with nobody listening")
	}
}

// A pass that did work drains again at once (more rows may be due); an idle
// pass waits for the poll or a kick.
func TestRunTransportDispatcher_DrainsWhileThereIsWork(t *testing.T) {
	p := &fakePass{onPass: func(n int32) (int, error) {
		if n < 4 {
			return 3, nil
		}
		return 0, nil
	}}
	startLoop(t, p, newTransportKick().wake(), time.Hour)
	eventually(t, "four back-to-back passes", func() bool { return p.calls.Load() == 4 })
	time.Sleep(50 * time.Millisecond)
	if n := p.calls.Load(); n != 4 {
		t.Fatalf("an idle pass must wait, got %d passes", n)
	}
}

// A failed pass is logged and the loop lives on (the poison-row carry
// isolates rows; a database blip must not end the loop).
func TestRunTransportDispatcher_AFailedPassDoesNotEndTheLoop(t *testing.T) {
	p := &fakePass{onPass: func(n int32) (int, error) {
		if n == 1 {
			return 0, errors.New("database blip")
		}
		return 0, nil
	}}
	k := newTransportKick()
	_, done := startLoop(t, p, k.wake(), 10*time.Millisecond)
	eventually(t, "passes after the failure", func() bool { return p.calls.Load() >= 3 })
	select {
	case <-done:
		t.Fatal("the loop ended on a failed pass")
	default:
	}
}

func TestRunTransportDispatcher_StopsOnCancelAndClosesDone(t *testing.T) {
	stop, done := startLoop(t, &fakePass{}, newTransportKick().wake(), time.Hour)
	stop()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("done never closed after the stop")
	}
}

// ADR-0057 and criterion 1: a panic in the loop is NOT recovered, so it
// takes the process down (a goroutine panic is fatal). The loop must not
// hide it behind a recover.
func TestRunTransportDispatcher_APanicIsNotSwallowed(t *testing.T) {
	var recovered any
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() { recovered = recover() }()
		runTransportDispatcher(context.Background(), make(chan struct{}),
			&fakePass{onPass: func(int32) (int, error) { panic("boom") }}, newTransportKick().wake(), time.Hour, quietLogger())
	}()
	wg.Wait()
	if recovered != "boom" {
		t.Fatalf("the panic must reach the goroutine's caller, got %v", recovered)
	}
}

// ---- fixture: the real use case over the memory doubles ----

type uowKey struct{}

// openUoW marks the context while fn runs, so the port double can tell.
type openUoW struct{ entered atomic.Int32 }

func (u *openUoW) Execute(ctx context.Context, fn func(context.Context) error) error {
	if ctx.Value(uowKey{}) != nil {
		return fn(ctx)
	}
	u.entered.Add(1)
	return fn(context.WithValue(ctx, uowKey{}, true))
}

type dispatchFixture struct {
	tasks     *memory.TaskRepo
	commands  *memory.TransportCommands
	equipment *memory.EquipmentCommands
	uow       *openUoW
	dispatch  *usecases.DispatchTransport
}

// newDispatchFixture holds one REQUEST row, due now, for task t1.
func newDispatchFixture(t *testing.T) *dispatchFixture {
	t.Helper()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	f := &dispatchFixture{tasks: memory.NewTaskRepo(), commands: memory.NewTransportCommands(),
		equipment: memory.NewEquipmentCommands(), uow: &openUoW{}}
	move, err := task.NewReplenishmentMove("req-1", "SKU-1", "WH1-AUTO-ASRS-ASRS1-00-00-S", "WH1-FWD-01-01-A", 4, "NORMAL")
	if err != nil {
		t.Fatal(err)
	}
	tk := task.NewReplenishmentTask("t1", shared.NewCPT(now.Add(time.Hour)), "replenish-req-1", shared.NewCapabilitySet(), move)
	if err := tk.MarkTransportRequested("TOTE-1", now); err != nil {
		t.Fatal(err)
	}
	if err := tk.EnterAwaitingContainer(); err != nil {
		t.Fatal(err)
	}
	if err := f.tasks.Save(context.Background(), tk); err != nil {
		t.Fatal(err)
	}
	req := ports.TransportRequest{RequestID: "t1-attempt-1", IdempotencyKey: "t1-attempt-1", ContainerID: "TOTE-1",
		Source: "WH1-AUTO-ASRS-ASRS1-00-00-S", Destination: "FWD1", Purpose: "REPLENISH", Priority: "NORMAL", DueBy: now.Add(time.Hour)}
	if err := f.commands.Enqueue(context.Background(), ports.TransportCommand{ID: "t1-attempt-1", TaskID: "t1",
		Kind: ports.TransportCommandRequest, Payload: req, IdempotencyKey: "t1-attempt-1", NextAttemptAt: now, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	f.dispatch = &usecases.DispatchTransport{Tasks: f.tasks, Commands: f.commands, Equipment: f.equipment,
		Publisher: events.NewBufferedPublisher(), Clock: memory.NewFixedClock(now),
		Config:     usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()},
		UnitOfWork: f.uow, Logger: quietLogger(), BatchSize: 10}
	return f
}
