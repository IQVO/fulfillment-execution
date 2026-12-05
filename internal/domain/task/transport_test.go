package task_test

import (
	"errors"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// Rule 1 golden: a task created without transport carries the zero
// transport — TransportNone, Attempt 0, empty container id, no order id,
// no refusal. Every task written before the transport correlation existed
// rehydrates to exactly this value.
func TestTransport_NewTaskCarriesZeroTransport(t *testing.T) {
	tk := newPickTask()
	got := tk.Transport()
	want := task.Transport{State: task.TransportNone, Attempt: 0}
	if got != want {
		t.Fatalf("expected zero transport %+v, got %+v", want, got)
	}
}

// Rule 2: the transport_request_id is derived, never minted twice for the
// same attempt (P4-R21): <taskId>-attempt-<n>.
func TestRequestIDFor_DerivesTaskIdPlusAttempt(t *testing.T) {
	tk := task.New(
		shared.TaskId("abc"),
		task.Pick,
		shared.NewCPT(time.Now().Add(time.Hour)),
		shared.OrderRef("order-1"),
		shared.NewCapabilitySet("pick"),
		false,
		false,
	)
	if got := tk.RequestIDFor(2); got != "abc-attempt-2" {
		t.Fatalf("expected abc-attempt-2, got %q", got)
	}
	if tk.RequestIDFor(1) == tk.RequestIDFor(2) {
		t.Fatalf("different attempts must derive different request ids")
	}
}

// driveTransport takes a fresh task to the wanted transport state through
// the legitimate transition path.
func driveTransport(t *testing.T, tk *task.Task, state task.TransportState) {
	t.Helper()
	if state == task.TransportNone {
		return
	}
	if err := tk.MarkTransportRequested("LPN-1", now); err != nil {
		t.Fatalf("drive to %s: request: %v", state, err)
	}
	switch state {
	case task.TransportRequested:
	case task.TransportAccepted:
		mustTransport(t, tk.MarkTransportAccepted("order-1", now))
	case task.TransportArrivedAtStation:
		mustTransport(t, tk.MarkTransportAccepted("order-1", now))
		mustTransport(t, tk.MarkContainerArrived(now))
	case task.TransportCompleted:
		mustTransport(t, tk.MarkTransportAccepted("order-1", now))
		mustTransport(t, tk.MarkTransportCompleted(now))
	case task.TransportFailed:
		mustTransport(t, tk.MarkTransportFailed("SUBSYSTEM_UNAVAILABLE", now))
	case task.TransportRejected:
		mustTransport(t, tk.MarkTransportRejected("UNKNOWN_CONTAINER", now))
	}
}

func mustTransport(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
}

// Rule 3: a first request from None stamps the container, moves the counter
// to attempt 1 and derives that attempt's request id.
func TestMarkTransportRequested_FromNone(t *testing.T) {
	tk := newPickTask()
	if err := tk.MarkTransportRequested("LPN-1", now); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got := tk.Transport()
	want := task.Transport{ContainerID: "LPN-1", Attempt: 1, State: task.TransportRequested}
	if got != want {
		t.Fatalf("expected %+v, got %+v", want, got)
	}
	if id := tk.RequestIDFor(got.Attempt); id != tk.RequestIDFor(1) {
		t.Fatalf("the current attempt id must be the derived attempt-1 id, got %q", id)
	}
}

// Rule 3: every active state refuses a second request — one active
// transport per task.
func TestMarkTransportRequested_RefusedWhileActive(t *testing.T) {
	for _, state := range []task.TransportState{task.TransportRequested, task.TransportAccepted, task.TransportArrivedAtStation} {
		t.Run(string(state), func(t *testing.T) {
			tk := newPickTask()
			driveTransport(t, tk, state)
			if err := tk.MarkTransportRequested("LPN-2", now); !errors.Is(err, task.ErrTransportActive) {
				t.Fatalf("expected ErrTransportActive, got %v", err)
			}
		})
	}
}

// Rule 3: the terminal boundary, table-walked — from every terminal state
// every transport mutation is refused with ErrTransportTerminal, except
// NextAttempt from Failed/Rejected.
func TestTransport_TerminalBoundary(t *testing.T) {
	mutations := map[string]func(tk *task.Task) error{
		"request":  func(tk *task.Task) error { return tk.MarkTransportRequested("LPN-2", now) },
		"accept":   func(tk *task.Task) error { return tk.MarkTransportAccepted("order-9", now) },
		"arrived":  func(tk *task.Task) error { return tk.MarkContainerArrived(now) },
		"complete": func(tk *task.Task) error { return tk.MarkTransportCompleted(now) },
		"fail":     func(tk *task.Task) error { return tk.MarkTransportFailed("X", now) },
		"reject":   func(tk *task.Task) error { return tk.MarkTransportRejected("X", now) },
	}
	for _, terminal := range []task.TransportState{task.TransportCompleted, task.TransportFailed, task.TransportRejected} {
		for name, mutate := range mutations {
			t.Run(string(terminal)+"/"+name, func(t *testing.T) {
				tk := newPickTask()
				driveTransport(t, tk, terminal)
				before := tk.Transport()
				if err := mutate(tk); !errors.Is(err, task.ErrTransportTerminal) {
					t.Fatalf("expected ErrTransportTerminal, got %v", err)
				}
				if got := tk.Transport(); got != before {
					t.Fatalf("a refused mutation must not change the transport: %+v -> %+v", before, got)
				}
			})
		}
	}
}

// Rule 3: NextAttempt is the ONLY way out of Failed/Rejected — it moves the
// aggregate back to None with Attempt+1 and clears OrderID/Refusal, keeping
// the container. The old request id never reappears (P4-R21).
func TestNextAttempt_FromFailedRemintsNeverReusesOldID(t *testing.T) {
	tk := task.New(
		shared.TaskId("abc"),
		task.Pick,
		shared.NewCPT(now.Add(time.Hour)),
		shared.OrderRef("order-1"),
		shared.NewCapabilitySet("pick"),
		false,
		false,
	)
	driveTransport(t, tk, task.TransportFailed)
	firstID := tk.RequestIDFor(1)
	if firstID != "abc-attempt-1" {
		t.Fatalf("precondition: first id is abc-attempt-1, got %q", firstID)
	}
	if err := tk.NextAttempt(now, 3); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got := tk.Transport()
	want := task.Transport{ContainerID: "LPN-1", Attempt: 2, State: task.TransportNone}
	if got != want {
		t.Fatalf("expected %+v, got %+v", want, got)
	}
	if tk.RequestIDFor(got.Attempt) == firstID {
		t.Fatalf("a failed id is never reused: %q reappeared", firstID)
	}
	if err := tk.MarkTransportRequested("LPN-1", now); err != nil {
		t.Fatalf("re-request after NextAttempt: %v", err)
	}
	if tk.RequestIDFor(tk.Transport().Attempt) == firstID {
		t.Fatalf("regression: %q re-minted after NextAttempt", firstID)
	}
}

// Rule 3: NextAttempt from Rejected behaves exactly as from Failed.
func TestNextAttempt_FromRejected(t *testing.T) {
	tk := newPickTask()
	driveTransport(t, tk, task.TransportRejected)
	if err := tk.NextAttempt(now, 3); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := tk.Transport(); got.Attempt != 2 || got.State != task.TransportNone {
		t.Fatalf("expected attempt 2 / None, got %+v", got)
	}
}

// Rule 3: the last spent attempt stalls — NextAttempt at the ceiling is
// ErrAttemptExhausted and changes nothing.
func TestNextAttempt_Exhausted(t *testing.T) {
	tk := newPickTask()
	driveTransport(t, tk, task.TransportFailed)
	mustTransport(t, tk.NextAttempt(now, 2))
	mustTransport(t, tk.MarkTransportRequested("LPN-1", now))
	mustTransport(t, tk.MarkTransportFailed("SUBSYSTEM_UNAVAILABLE", now))
	before := tk.Transport()
	if err := tk.NextAttempt(now, 2); !errors.Is(err, task.ErrAttemptExhausted) {
		t.Fatalf("expected ErrAttemptExhausted, got %v", err)
	}
	if got := tk.Transport(); got != before {
		t.Fatalf("an exhausted attempt must not change the transport: %+v -> %+v", before, got)
	}
}

// Rule 3: NextAttempt is refused where there is no spent attempt.
func TestNextAttempt_RefusedOutsideFailedRejected(t *testing.T) {
	cases := []struct {
		state task.TransportState
		want  error
	}{
		{task.TransportNone, task.ErrNoActiveTransport},
		{task.TransportRequested, task.ErrTransportActive},
		{task.TransportAccepted, task.ErrTransportActive},
		{task.TransportArrivedAtStation, task.ErrTransportActive},
		{task.TransportCompleted, task.ErrTransportTerminal},
	}
	for _, tc := range cases {
		t.Run(string(tc.state), func(t *testing.T) {
			tk := newPickTask()
			driveTransport(t, tk, tc.state)
			if err := tk.NextAttempt(now, 3); !errors.Is(err, tc.want) {
				t.Fatalf("expected %v, got %v", tc.want, err)
			}
		})
	}
}

// Rule 3: accept moves Requested -> Accepted and stamps the order id.
func TestMarkTransportAccepted_FromRequested(t *testing.T) {
	tk := newPickTask()
	driveTransport(t, tk, task.TransportRequested)
	if err := tk.MarkTransportAccepted("order-1", now); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got := tk.Transport()
	if got.State != task.TransportAccepted || got.OrderID != "order-1" {
		t.Fatalf("expected Accepted/order-1, got %+v", got)
	}
}

// Rule 3: the arrival-before-acceptance race — a ContainerArrivedAtStation
// fact may beat the answer application (MFC matches by reference): arrival
// applies from Requested too, and the late accept still stamps the order id.
func TestMarkContainerArrived_BeforeAcceptance(t *testing.T) {
	tk := newPickTask()
	driveTransport(t, tk, task.TransportRequested)
	if err := tk.MarkContainerArrived(now); err != nil {
		t.Fatalf("arrival from Requested: %v", err)
	}
	if got := tk.Transport(); got.State != task.TransportArrivedAtStation {
		t.Fatalf("expected ArrivedAtStation, got %+v", got)
	}
	if err := tk.MarkTransportAccepted("order-1", now); err != nil {
		t.Fatalf("late accept after arrival: %v", err)
	}
	got := tk.Transport()
	if got.State != task.TransportArrivedAtStation || got.OrderID != "order-1" {
		t.Fatalf("late accept must keep ArrivedAtStation and stamp the order id, got %+v", got)
	}
}

// Rule 3: arrival from anything with no active transport is
// ErrNoActiveTransport — logged-skip territory for the use case.
func TestMarkContainerArrived_NoActiveTransport(t *testing.T) {
	tk := newPickTask()
	if err := tk.MarkContainerArrived(now); !errors.Is(err, task.ErrNoActiveTransport) {
		t.Fatalf("expected ErrNoActiveTransport, got %v", err)
	}
}

// Rule 3: completion requires an accepted transport order.
func TestMarkTransportCompleted_ValidStates(t *testing.T) {
	for _, state := range []task.TransportState{task.TransportAccepted, task.TransportArrivedAtStation} {
		t.Run(string(state), func(t *testing.T) {
			tk := newPickTask()
			driveTransport(t, tk, state)
			if err := tk.MarkTransportCompleted(now); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got := tk.Transport(); got.State != task.TransportCompleted {
				t.Fatalf("expected Completed, got %+v", got)
			}
		})
	}
	tk := newPickTask()
	driveTransport(t, tk, task.TransportRequested)
	if err := tk.MarkTransportCompleted(now); !errors.Is(err, task.ErrNoActiveTransport) {
		t.Fatalf("complete before acceptance: expected ErrNoActiveTransport, got %v", err)
	}
}

// Rule 3: failure records the MFC reason from any active state.
func TestMarkTransportFailed_RecordsReason(t *testing.T) {
	for _, state := range []task.TransportState{task.TransportRequested, task.TransportAccepted, task.TransportArrivedAtStation} {
		t.Run(string(state), func(t *testing.T) {
			tk := newPickTask()
			driveTransport(t, tk, state)
			if err := tk.MarkTransportFailed("SUBSYSTEM_UNAVAILABLE", now); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			got := tk.Transport()
			if got.State != task.TransportFailed || got.Refusal != "SUBSYSTEM_UNAVAILABLE" {
				t.Fatalf("expected Failed/SUBSYSTEM_UNAVAILABLE, got %+v", got)
			}
		})
	}
	tk := newPickTask()
	if err := tk.MarkTransportFailed("X", now); !errors.Is(err, task.ErrNoActiveTransport) {
		t.Fatalf("fail with no transport: expected ErrNoActiveTransport, got %v", err)
	}
}

// Rule 3: rejection records the refusal and ends the attempt — the
// asynchronous twin of the 422 (D7).
func TestMarkTransportRejected_FromRequested(t *testing.T) {
	tk := newPickTask()
	driveTransport(t, tk, task.TransportRequested)
	if err := tk.MarkTransportRejected("UNKNOWN_CONTAINER", now); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got := tk.Transport()
	if got.State != task.TransportRejected || got.Refusal != "UNKNOWN_CONTAINER" {
		t.Fatalf("expected Rejected/UNKNOWN_CONTAINER, got %+v", got)
	}
}

// Rule 6: WithTransport restores every transport field without
// re-validating (repository rehydration), and a rehydrated task without
// transport carries the exact zero value.
func TestWithTransport_RehydratesVerbatim(t *testing.T) {
	tr := task.Transport{ContainerID: "LPN-9", Attempt: 3, OrderID: "order-7", State: task.TransportAccepted}
	tk := newPickTask().WithTransport(tr)
	if got := tk.Transport(); got != tr {
		t.Fatalf("expected %+v, got %+v", tr, got)
	}
	zero := newPickTask().WithTransport(task.Transport{State: task.TransportNone})
	if got := zero.Transport(); got != (task.Transport{State: task.TransportNone}) {
		t.Fatalf("zero transport golden: got %+v", got)
	}
}
