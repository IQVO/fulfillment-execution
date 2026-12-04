package task_test

import (
	"errors"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// Rule 4: a Pending task with a requested transport may enter
// AwaitingContainer.
func TestEnterAwaitingContainer_FromPendingWithRequestedTransport(t *testing.T) {
	tk := newPickTask()
	mustTransport(t, tk.MarkTransportRequested("LPN-1", now))
	if err := tk.EnterAwaitingContainer(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tk.Status() != task.AwaitingContainer {
		t.Fatalf("expected AwaitingContainer, got %s", tk.Status())
	}
}

// Rule 4: an accepted (not yet arrived) transport also qualifies.
func TestEnterAwaitingContainer_FromPendingWithAcceptedTransport(t *testing.T) {
	tk := newPickTask()
	driveTransport(t, tk, task.TransportAccepted)
	if err := tk.EnterAwaitingContainer(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tk.Status() != task.AwaitingContainer {
		t.Fatalf("expected AwaitingContainer, got %s", tk.Status())
	}
}

// Rule 4: without an in-flight transport there is nothing to wait for.
func TestEnterAwaitingContainer_RefusedWithoutActiveTransport(t *testing.T) {
	for _, state := range []task.TransportState{task.TransportNone, task.TransportCompleted, task.TransportFailed, task.TransportRejected} {
		t.Run(string(state), func(t *testing.T) {
			tk := newPickTask()
			driveTransport(t, tk, state)
			if err := tk.EnterAwaitingContainer(); !errors.Is(err, task.ErrNoActiveTransport) {
				t.Fatalf("expected ErrNoActiveTransport, got %v", err)
			}
			if tk.Status() != task.Pending {
				t.Fatalf("a refused enter must not change the status, got %s", tk.Status())
			}
		})
	}
}

// Rule 4 (task 2 review F1): entry requires a transport in Requested or
// Accepted — an already-arrived container leaves nothing to wait for. The
// arrival fact can beat the enter (the same race that lets it beat the
// answer application), and admitting it here would strand the task:
// AwaitingContainer with no further arrival ever coming, never claimable.
func TestEnterAwaitingContainer_RefusedAfterArrival(t *testing.T) {
	tk := newPickTask()
	mustTransport(t, tk.MarkTransportRequested("LPN-1", now))
	mustTransport(t, tk.MarkContainerArrived(now)) // arrival beats the await
	if err := tk.EnterAwaitingContainer(); !errors.Is(err, task.ErrNoActiveTransport) {
		t.Fatalf("entering AwaitingContainer after the container arrived must be refused with ErrNoActiveTransport, got %v", err)
	}
	if tk.Status() != task.Pending {
		t.Fatalf("a refused enter must keep the task claimable, got %s", tk.Status())
	}
	if !tk.IsAvailable(now) {
		t.Fatal("the task whose container already arrived must stay available")
	}
}

// Rule 4: only a Pending task can start waiting — a claimed task is already
// being worked, a completed one is done.
func TestEnterAwaitingContainer_RefusedFromClaimedAndCompleted(t *testing.T) {
	claimed := newPickTask()
	mustTransport(t, claimed.MarkTransportRequested("LPN-1", now))
	if err := claimed.Claim(shared.StationId("s1"), shared.NewCapabilitySet("pick"), now, time.Minute); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := claimed.EnterAwaitingContainer(); !errors.Is(err, task.ErrAlreadyClaimed) {
		t.Fatalf("expected ErrAlreadyClaimed, got %v", err)
	}
	completed := newPickTask()
	if err := completed.Claim(shared.StationId("s1"), shared.NewCapabilitySet("pick"), now, time.Minute); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := completed.Complete(shared.StationId("s1"), now); err != nil {
		t.Fatalf("complete: %v", err)
	}
	if err := completed.EnterAwaitingContainer(); !errors.Is(err, task.ErrAlreadyCompleted) {
		t.Fatalf("expected ErrAlreadyCompleted, got %v", err)
	}
}

// Rule 4: an AwaitingContainer task is never available, regardless of CPT.
func TestIsAvailable_FalseWhileAwaitingContainer(t *testing.T) {
	tk := newPickTask()
	mustTransport(t, tk.MarkTransportRequested("LPN-1", now))
	mustTransport(t, tk.EnterAwaitingContainer())
	if tk.IsAvailable(now) {
		t.Fatalf("AwaitingContainer must not be available before CPT")
	}
	if tk.IsAvailable(tk.CPT().Time().Add(time.Hour)) {
		t.Fatalf("AwaitingContainer must not be available after CPT")
	}
}

// Rule 4: the container's arrival flips AwaitingContainer back to Pending —
// the task is claimable again.
func TestMarkContainerArrived_FlipsAwaitingContainerToPending(t *testing.T) {
	tk := newPickTask()
	mustTransport(t, tk.MarkTransportRequested("LPN-1", now))
	mustTransport(t, tk.EnterAwaitingContainer())
	mustTransport(t, tk.MarkContainerArrived(now))
	if tk.Status() != task.Pending {
		t.Fatalf("expected Pending after arrival, got %s", tk.Status())
	}
	if !tk.IsAvailable(now) {
		t.Fatalf("the task must be available once its container arrived")
	}
	if err := tk.Claim(shared.StationId("s1"), shared.NewCapabilitySet("pick"), now, time.Minute); err != nil {
		t.Fatalf("claim after arrival: %v", err)
	}
}

// Rule 4: Claim/RenewLease/Complete refuse from AwaitingContainer with the
// exact existing not-available errors.
func TestClaimRenewComplete_RefusedFromAwaitingContainer(t *testing.T) {
	newAwaiting := func() *task.Task {
		tk := newPickTask()
		mustTransport(t, tk.MarkTransportRequested("LPN-1", now))
		mustTransport(t, tk.EnterAwaitingContainer())
		return tk
	}
	if err := newAwaiting().Claim(shared.StationId("s1"), shared.NewCapabilitySet("pick"), now, time.Minute); !errors.Is(err, task.ErrAlreadyClaimed) {
		t.Fatalf("claim: expected ErrAlreadyClaimed, got %v", err)
	}
	if err := newAwaiting().RenewLease(shared.StationId("s1"), now, time.Minute); !errors.Is(err, task.ErrNotClaimed) {
		t.Fatalf("renew: expected ErrNotClaimed, got %v", err)
	}
	if err := newAwaiting().Complete(shared.StationId("s1"), now); !errors.Is(err, task.ErrNotClaimed) {
		t.Fatalf("complete: expected ErrNotClaimed, got %v", err)
	}
}

// Rule 5: the new status parses and serializes as its plain string.
func TestParseStatus_AwaitingContainerRoundTrips(t *testing.T) {
	got, err := task.ParseStatus("AwaitingContainer")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != task.AwaitingContainer {
		t.Fatalf("expected AwaitingContainer, got %q", got)
	}
	if string(task.AwaitingContainer) != "AwaitingContainer" {
		t.Fatalf("serialization stays the plain string, got %q", string(task.AwaitingContainer))
	}
}

// Rule 6: Rehydrate restores AwaitingContainer and, without transport
// columns, reports the exact zero transport — every pre-transport row.
func TestRehydrate_RestoresAwaitingContainerAndZeroTransport(t *testing.T) {
	tk := task.Rehydrate(
		shared.TaskId("t9"),
		task.Pick,
		task.AwaitingContainer,
		shared.NewCPT(now.Add(time.Hour)),
		shared.OrderRef("order-1"),
		shared.NewCapabilitySet("pick"),
		nil,
		false,
		false,
		nil,
	)
	if tk.Status() != task.AwaitingContainer {
		t.Fatalf("expected AwaitingContainer, got %s", tk.Status())
	}
	if got := tk.Transport(); got != (task.Transport{State: task.TransportNone}) {
		t.Fatalf("zero transport golden: got %+v", got)
	}
}
