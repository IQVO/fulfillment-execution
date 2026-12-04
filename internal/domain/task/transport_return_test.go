package task_test

import (
	"errors"
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// D4c: after the pick, the container goes back to the AS/RS as a new leg.
// The leg is a NEW attempt (a new id), valid only once the container
// reached the station.
func TestBeginReturnLeg_FromArrivedOrCompletedMintsNextAttempt(t *testing.T) {
	for _, state := range []task.TransportState{task.TransportArrivedAtStation, task.TransportCompleted} {
		t.Run(string(state), func(t *testing.T) {
			tk := newPickTask()
			driveTransport(t, tk, state)
			if err := tk.BeginReturnLeg(now); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			got := tk.Transport()
			if got.Attempt != 2 || got.State != task.TransportNone || got.OrderID != "" || got.ContainerID != "LPN-1" {
				t.Fatalf("return leg must be attempt 2 from None keeping the container, got %+v", got)
			}
			if err := tk.MarkTransportRequested("LPN-1", now); err != nil {
				t.Fatalf("the new leg must be requestable: %v", err)
			}
			if tk.RequestIDFor(tk.Transport().Attempt) != "t1-attempt-2" {
				t.Fatalf("the return leg id is the next attempt's")
			}
		})
	}
}

func TestBeginReturnLeg_RefusedWhenNothingArrived(t *testing.T) {
	cases := map[task.TransportState]error{
		task.TransportNone:      task.ErrNoActiveTransport,
		task.TransportFailed:    task.ErrNoActiveTransport,
		task.TransportRejected:  task.ErrNoActiveTransport,
		task.TransportRequested: task.ErrTransportActive,
		task.TransportAccepted:  task.ErrTransportActive,
	}
	for state, want := range cases {
		tk := newPickTask()
		driveTransport(t, tk, state)
		before := tk.Transport()
		if err := tk.BeginReturnLeg(now); !errors.Is(err, want) {
			t.Errorf("%s: want %v, got %v", state, want, err)
		}
		if tk.Transport() != before {
			t.Errorf("%s: a refused begin must not change the transport", state)
		}
	}
}

// M3 ruling: the retry budget is per leg. The counter keeps growing (ids are
// never reused) but MaxAttempts counts attempts inside one leg.
func TestBeginReturnLeg_StartsAFreshRetryBudget(t *testing.T) {
	tk := newPickTask()
	driveTransport(t, tk, task.TransportRejected)
	if err := tk.NextAttempt(now, 2); err != nil {
		t.Fatal(err)
	}
	if err := tk.MarkTransportRequested("LPN-1", now); err != nil {
		t.Fatal(err)
	}
	if err := tk.MarkTransportAccepted("to-2", now); err != nil {
		t.Fatal(err)
	}
	if err := tk.MarkContainerArrived(now); err != nil {
		t.Fatal(err)
	}
	if got := tk.Transport().LegAttempt(); got != 2 {
		t.Fatalf("pick leg used 2 attempts, got %d", got)
	}
	if err := tk.BeginReturnLeg(now); err != nil {
		t.Fatal(err)
	}
	if got := tk.Transport(); got.Attempt != 3 || got.LegAttempt() != 1 {
		t.Fatalf("RETURN is attempt 3 and leg attempt 1, got %+v", got)
	}
	_ = tk.MarkTransportRequested("LPN-1", now)
	_ = tk.MarkTransportRejected("CONTAINER_BUSY", now)
	if err := tk.NextAttempt(now, 2); err != nil {
		t.Fatalf("the RETURN leg has its own budget of 2: %v", err)
	}
	_ = tk.MarkTransportRequested("LPN-1", now)
	_ = tk.MarkTransportRejected("CONTAINER_BUSY", now)
	if err := tk.NextAttempt(now, 2); !errors.Is(err, task.ErrAttemptExhausted) {
		t.Fatalf("the RETURN leg's second attempt is its last, got %v", err)
	}
}
