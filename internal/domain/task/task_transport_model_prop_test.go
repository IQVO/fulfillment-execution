package task_test

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// transportModel is the oracle of a task's container transport (plan 05b) and the
// AwaitingContainer parking it drives: the transport state, the attempt counter and the base of
// the current leg, the correlation fields, and the task status, as plain values.
type transportModel struct {
	tk          *task.Task
	clock       time.Time
	maxAttempts int

	tstate    task.TransportState
	attempt   int
	legBase   int
	container string
	orderID   string
	refusal   string

	status    task.Status
	expiry    time.Time
	exhausted bool
}

func (m *transportModel) state() string {
	if m.status == task.AwaitingContainer {
		return "AWAITING/" + string(m.tstate)
	}
	return string(m.tstate)
}

func (m *transportModel) terminal() bool {
	return m.tstate == task.TransportCompleted || m.tstate == task.TransportFailed || m.tstate == task.TransportRejected
}

func (m *transportModel) live() bool {
	return m.tstate == task.TransportRequested || m.tstate == task.TransportAccepted || m.tstate == task.TransportArrivedAtStation
}

func (m *transportModel) expect(t *rapid.T, op string, got, want error) {
	switch {
	case want != nil && !errors.Is(got, want):
		t.Fatalf("%s with transport %s attempt %d/leg %d, task %s: got %v, want %v", op, m.tstate, m.attempt, m.legBase, m.status, got, want)
	case want == nil && got != nil:
		t.Fatalf("%s with transport %s, task %s: unexpected %v", op, m.tstate, m.status, got)
	}
}

// guard is the refusal shared by every Mark* command: a terminal transport takes nothing more,
// and one that was never requested (or was reset) has nothing to update.
func (m *transportModel) guard() error {
	if m.terminal() {
		return task.ErrTransportTerminal
	}
	if !m.live() {
		return task.ErrNoActiveTransport
	}
	return nil
}

func (m *transportModel) unpark() {
	if m.status == task.AwaitingContainer {
		m.status = task.Pending
	}
}

func (m *transportModel) requested(t *rapid.T) {
	c := rapid.SampledFrom([]string{"TOTE-1", "TOTE-2", ""}).Draw(t, "container")
	err := m.tk.MarkTransportRequested(c, m.clock)
	switch {
	case m.terminal():
		m.expect(t, "requested", err, task.ErrTransportTerminal)
	case m.live():
		m.expect(t, "requested", err, task.ErrTransportActive)
	default:
		m.expect(t, "requested", err, nil)
		if m.attempt == 0 {
			m.attempt = 1
		}
		m.container, m.orderID, m.refusal, m.tstate = c, "", "", task.TransportRequested
	}
}

func (m *transportModel) accepted(t *rapid.T) {
	o := rapid.SampledFrom([]string{"ORD-1", "ORD-2"}).Draw(t, "transportOrder")
	err := m.tk.MarkTransportAccepted(o, m.clock)
	want := m.guard()
	if want == nil && m.tstate == task.TransportAccepted {
		want = task.ErrNoActiveTransport // an accepted transport cannot be accepted again
	}
	m.expect(t, "accepted", err, want)
	if want != nil {
		return
	}
	if m.tstate == task.TransportRequested {
		m.tstate = task.TransportAccepted
	}
	m.orderID = o // a late acceptance after arrival only records the order id
}

func (m *transportModel) arrived(t *rapid.T) {
	err := m.tk.MarkContainerArrived(m.clock)
	want := m.guard()
	m.expect(t, "arrived", err, want)
	if want == nil {
		m.tstate = task.TransportArrivedAtStation
		m.unpark()
	}
}

func (m *transportModel) completed(t *rapid.T) {
	err := m.tk.MarkTransportCompleted(m.clock)
	want := m.guard()
	if want == nil && m.tstate == task.TransportRequested {
		want = task.ErrNoActiveTransport // never accepted: nothing to complete
	}
	m.expect(t, "completed", err, want)
	if want == nil {
		m.tstate = task.TransportCompleted
		m.unpark()
	}
}

func (m *transportModel) failed(t *rapid.T) {
	r := rapid.SampledFrom([]string{"jam", "no-route"}).Draw(t, "reason")
	err := m.tk.MarkTransportFailed(r, m.clock)
	want := m.guard()
	m.expect(t, "failed", err, want)
	if want == nil {
		m.tstate, m.refusal = task.TransportFailed, r
	}
}

func (m *transportModel) rejected(t *rapid.T) {
	r := rapid.SampledFrom([]string{"unknown-container", "busy"}).Draw(t, "reason")
	err := m.tk.MarkTransportRejected(r, m.clock)
	want := m.guard()
	if want == nil && m.tstate != task.TransportRequested {
		want = task.ErrNoActiveTransport // only a request can be rejected
	}
	m.expect(t, "rejected", err, want)
	if want == nil {
		m.tstate, m.refusal = task.TransportRejected, r
	}
}

func (m *transportModel) nextAttempt(t *rapid.T) {
	err := m.tk.NextAttempt(m.clock, m.maxAttempts)
	switch {
	case m.tstate == task.TransportCompleted:
		m.expect(t, "next-attempt", err, task.ErrTransportTerminal)
	case m.live():
		m.expect(t, "next-attempt", err, task.ErrTransportActive)
	case !m.terminal():
		m.expect(t, "next-attempt", err, task.ErrNoActiveTransport)
	case m.attempt-m.legBase >= m.maxAttempts:
		m.expect(t, "next-attempt", err, task.ErrAttemptExhausted)
		m.exhausted = true
	default:
		m.expect(t, "next-attempt", err, nil)
		m.attempt++
		m.orderID, m.refusal, m.tstate = "", "", task.TransportNone
	}
}

// returnLeg starts the return trip of a container that reached the station: the leg's attempt
// budget restarts from the current attempt, and the container id is kept.
func (m *transportModel) returnLeg(t *rapid.T) {
	err := m.tk.BeginReturnLeg(m.clock)
	switch m.tstate {
	case task.TransportArrivedAtStation, task.TransportCompleted:
		m.expect(t, "return-leg", err, nil)
		m.legBase = m.attempt
		m.attempt++
		m.orderID, m.refusal, m.tstate = "", "", task.TransportNone
	case task.TransportRequested, task.TransportAccepted:
		m.expect(t, "return-leg", err, task.ErrTransportActive)
	default:
		m.expect(t, "return-leg", err, task.ErrNoActiveTransport)
	}
}

func (m *transportModel) enterAwaiting(t *rapid.T) {
	err := m.tk.EnterAwaitingContainer()
	switch {
	case m.status == task.Completed:
		m.expect(t, "enter-awaiting", err, task.ErrAlreadyCompleted)
	case m.status != task.Pending:
		m.expect(t, "enter-awaiting", err, task.ErrAlreadyClaimed)
	case m.tstate != task.TransportRequested && m.tstate != task.TransportAccepted:
		m.expect(t, "enter-awaiting", err, task.ErrNoActiveTransport)
	default:
		m.expect(t, "enter-awaiting", err, nil)
		m.status = task.AwaitingContainer
	}
}

// claim: a parked task is never claimable; otherwise a claim by s1 holds a 60 s lease.
func (m *transportModel) claim(t *rapid.T) {
	m.clock = m.clock.Add(time.Duration(rapid.IntRange(0, 90).Draw(t, "tickSec")) * time.Second)
	err := m.tk.Claim("s1", shared.NewCapabilitySet(), m.clock, time.Minute)
	if m.status == task.Claimed && !m.clock.Before(m.expiry) {
		m.status = task.Pending
	}
	switch m.status {
	case task.Completed:
		m.expect(t, "claim", err, task.ErrAlreadyCompleted)
	case task.Claimed, task.AwaitingContainer:
		m.expect(t, "claim", err, task.ErrAlreadyClaimed)
	default:
		m.expect(t, "claim", err, nil)
		m.status, m.expiry = task.Claimed, m.clock.Add(time.Minute)
	}
}

func (m *transportModel) complete(t *rapid.T) {
	err := m.tk.Complete("s1", m.clock)
	switch m.status {
	case task.Completed:
		m.expect(t, "complete", err, task.ErrAlreadyCompleted)
	case task.Claimed:
		if !m.clock.Before(m.expiry) {
			m.expect(t, "complete", err, task.ErrNotClaimed)
			m.status = task.Pending
			return
		}
		m.expect(t, "complete", err, nil)
		m.status = task.Completed
	default:
		m.expect(t, "complete", err, task.ErrNotClaimed)
	}
}

func (m *transportModel) wantTransport() task.Transport {
	return task.Transport{ContainerID: m.container, Attempt: m.attempt, OrderID: m.orderID, State: m.tstate, Refusal: m.refusal, LegBase: m.legBase}
}

// check: the transport, its leg attempt and request id, and the task status agree with the
// model; a parked task is never available; and WithTransport restores the same task.
func (m *transportModel) check(t *rapid.T) {
	tr := m.tk.Transport()
	if !reflect.DeepEqual(tr, m.wantTransport()) || m.tk.Status() != m.status {
		t.Fatalf("transport %+v status %s, model %+v %s", tr, m.tk.Status(), m.wantTransport(), m.status)
	}
	if tr.LegAttempt() != m.attempt-m.legBase || tr.State.Terminal() != m.terminal() || tr.State.Active() != m.live() {
		t.Fatalf("transport %+v: leg attempt %d terminal %v active %v", tr, tr.LegAttempt(), tr.State.Terminal(), tr.State.Active())
	}
	if got, want := m.tk.RequestIDFor(m.attempt), fmt.Sprintf("t-1-attempt-%d", m.attempt); got != want {
		t.Fatalf("RequestIDFor(%d) = %q, want %q", m.attempt, got, want)
	}
	if m.status == task.AwaitingContainer && m.tk.IsAvailable(m.clock.Add(24*time.Hour)) {
		t.Fatal("a task awaiting its container is available")
	}
	tk := m.tk
	back := task.Rehydrate(tk.Id(), tk.Type(), tk.Status(), tk.CPT(), tk.OrderRef(), tk.RequiredCapabilities(), tk.Lease(), tk.Fragile(), tk.GiftWrap(), tk.ClaimedAt()).WithTransport(tk.Transport())
	if !reflect.DeepEqual(back.Transport(), tr) || back.Status() != tk.Status() {
		t.Fatalf("WithTransport(%+v) restored %+v", tr, back.Transport())
	}
}

// advance pushes the transport along its happy path (request, accept, arrive, complete, return
// leg) or, when it failed, into the next attempt, using the same postconditions.
func (m *transportModel) advance(t *rapid.T) {
	switch m.tstate {
	case task.TransportNone:
		m.requested(t)
	case task.TransportRequested:
		m.accepted(t)
	case task.TransportAccepted:
		m.arrived(t)
	case task.TransportArrivedAtStation:
		m.completed(t)
	case task.TransportCompleted:
		m.returnLeg(t)
	default:
		m.nextAttempt(t)
	}
}

func runTransportModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		start := time.Unix(rapid.Int64Range(0, 2_000_000_000).Draw(t, "start"), 0).UTC()
		m := &transportModel{clock: start, tstate: task.TransportNone, status: task.Pending, maxAttempts: rapid.IntRange(1, 3).Draw(t, "maxAttempts"),
			tk: task.New("t-1", task.Pick, shared.NewCPT(start.Add(time.Hour)), "order-1", shared.NewCapabilitySet(), false, false)}
		cov.loop(t, []weightedAction{
			{"requested", 3, m.requested}, {"accepted", 2, m.accepted}, {"arrived", 2, m.arrived}, {"completed", 2, m.completed},
			{"failed", 2, m.failed}, {"rejected", 2, m.rejected}, {"nextAttempt", 3, m.nextAttempt}, {"returnLeg", 1, m.returnLeg},
			{"enterAwaiting", 3, m.enterAwaiting}, {"claim", 1, m.claim}, {"complete", 1, m.complete}, {"advance", 3, m.advance},
		}, m.check, func() string {
			if m.exhausted {
				m.exhausted = false
				return "EXHAUSTED"
			}
			return m.state()
		})
	})
}

// TestTaskTransportModelProp drives one task's container transport through random Requested /
// Accepted / Arrived / Completed / Failed / Rejected / NextAttempt / BeginReturnLeg calls, with
// EnterAwaitingContainer, Claim and Complete in between: every transition outside the documented
// graph is refused with its error and changes nothing, attempts count per leg up to the limit,
// a parked task is never claimable and returns to the pool exactly when its container arrives
// or its transport completes, and the transport columns restore verbatim.
func TestTaskTransportModelProp(t *testing.T) { runTransportModel(t, nil) }

// TestTaskTransportModelPropCoverage: every command runs, every transport state is reached,
// with the task parked and not, and the attempt budget is exhausted at least once.
func TestTaskTransportModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runTransportModel(t, cov)
	cov.require(t, "None", "Requested", "Accepted", "ArrivedAtStation", "Completed", "Failed", "Rejected",
		"AWAITING/Requested", "AWAITING/Accepted", "AWAITING/Failed", "EXHAUSTED")
}
