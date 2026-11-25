package task_test

import (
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
	tk := task.New(
		shared.TaskId("t1"),
		task.Pick,
		shared.NewCPT(time.Now().Add(time.Hour)),
		shared.OrderRef("order-1"),
		shared.NewCapabilitySet("pick"),
		false,
		false,
	)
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
