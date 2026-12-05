// Package repotest holds the contract suites that the in-memory doubles and
// the Postgres repositories must pass identically (plan 05b, task 6): one
// suite, two implementations, so the doubles the use-case tests trust cannot
// drift from the adapters production runs.
package repotest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

// CommandsHarness is what a TransportCommands implementation hands the suite.
// Seed makes the task a command row may reference exist (a foreign key in
// Postgres, a no-op in memory).
type CommandsHarness struct {
	Store ports.TransportCommands
	Seed  func(t *testing.T, taskID string)
}

const firstID = "t1-attempt-1"

var base = time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)

func request(taskID, id string) ports.TransportRequest {
	return ports.TransportRequest{
		RequestID: id, ContainerID: "LPN-" + taskID, Source: "WH1-AUTO-ASRS-01-00-00-S",
		Destination: "PK1", Purpose: "PICK", Priority: "NORMAL",
		DueBy: base.Add(2 * time.Hour), IdempotencyKey: "key-" + id,
	}
}

func cmd(taskID, id string, next, created time.Time) ports.TransportCommand {
	return ports.TransportCommand{
		ID: id, TaskID: taskID, Kind: ports.TransportCommandRequest,
		Payload: request(taskID, id), IdempotencyKey: "key-" + id,
		NextAttemptAt: next, CreatedAt: created,
	}
}

// RunTransportCommands runs the shared TransportCommands contract against a
// fresh store per case.
func RunTransportCommands(t *testing.T, fresh func(t *testing.T) CommandsHarness) {
	cases := []struct {
		name string
		run  func(t *testing.T, h CommandsHarness)
	}{
		{"EnqueueRoundTripsEveryField", roundTrip},
		{"CreatedAtIsStoredAsSuppliedNotNow", createdAtAsSupplied},
		{"EnqueueOfAnExistingIdIsANoOpAndKeepsTheFirstRow", duplicateIDNoOp},
		{"SameRequestIdUnderAnotherCommandIdIsRefused", duplicateRequestID},
		{"AttemptsOfOneTaskCoexist", attemptsCoexist},
		{"CancelMayShareTheRequestIdOfItsRequest", cancelSharesRequestID},
		{"DueReturnsOnlyPendingDueRowsOldestFirst", dueOrder},
		{"DueHonoursTheLimit", dueLimit},
		{"RescheduleKeepsPendingAndCreatedAt", reschedule},
		{"MarkDoneAndMarkFailedClose", closing},
		{"RetractClosesOnlyANeverTriedFutureRow", retract},
		{"FindByIDOfAnUnknownRowIsNil", findUnknown},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.run(t, fresh(t)) })
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func enqueue(t *testing.T, h CommandsHarness, c ports.TransportCommand) {
	t.Helper()
	h.Seed(t, c.TaskID)
	must(t, h.Store.Enqueue(context.Background(), c))
}

func roundTrip(t *testing.T, h CommandsHarness) {
	c := cmd("t1", firstID, base, base.Add(-time.Minute))
	enqueue(t, h, c)
	got, err := h.Store.FindByID(context.Background(), c.ID)
	must(t, err)
	if got == nil {
		t.Fatal("FindByID = nil")
	}
	if diff := diffCommand(*got, c); diff != "" {
		t.Fatalf("round trip lost %s:\n got %+v\nwant %+v", diff, *got, c)
	}
}

// createdAtAsSupplied is the Task 3 carry: a re-minted attempt carries
// enqueue time + backoff (10 minutes ahead) and the 300 s same-key deadline
// reads it, so a store that stamped now() would spend the attempt at once.
func createdAtAsSupplied(t *testing.T, h CommandsHarness) {
	due := time.Now().UTC().Add(10 * time.Minute).Truncate(time.Microsecond)
	enqueue(t, h, cmd("t1", "t1-attempt-2", due, due))
	got, err := h.Store.FindByID(context.Background(), "t1-attempt-2")
	must(t, err)
	if got == nil || !got.CreatedAt.Equal(due) {
		t.Fatalf("CreatedAt = %v, want the supplied %v (10 min ahead of now)", got, due)
	}
}

func duplicateIDNoOp(t *testing.T, h CommandsHarness) {
	first := cmd("t1", firstID, base, base)
	enqueue(t, h, first)
	again := first
	again.NextAttemptAt, again.CreatedAt = base.Add(time.Hour), base.Add(time.Hour)
	must(t, h.Store.Enqueue(context.Background(), again))
	got, _ := h.Store.FindByID(context.Background(), first.ID)
	if got == nil || !got.CreatedAt.Equal(base) || !got.NextAttemptAt.Equal(base) {
		t.Fatalf("the first row must win, got %+v", got)
	}
}

func duplicateRequestID(t *testing.T, h CommandsHarness) {
	enqueue(t, h, cmd("t1", firstID, base, base))
	other := cmd("t1", "another-command-id", base, base)
	other.Payload.RequestID = firstID
	err := h.Store.Enqueue(context.Background(), other)
	if !errors.Is(err, ports.ErrTransportRequestExists) {
		t.Fatalf("Enqueue = %v, want ports.ErrTransportRequestExists", err)
	}
}

func attemptsCoexist(t *testing.T, h CommandsHarness) {
	enqueue(t, h, cmd("t1", firstID, base, base))
	enqueue(t, h, cmd("t1", "t1-attempt-2", base, base))
	for _, id := range []string{firstID, "t1-attempt-2"} {
		if got, _ := h.Store.FindByID(context.Background(), id); got == nil {
			t.Fatalf("%s missing", id)
		}
	}
}

func cancelSharesRequestID(t *testing.T, h CommandsHarness) {
	enqueue(t, h, cmd("t1", firstID, base, base))
	c := cmd("t1", "cancel-t1-attempt-1", base, base)
	c.Kind = ports.TransportCommandCancel
	c.Payload.RequestID = firstID
	enqueue(t, h, c)
	got, _ := h.Store.FindByID(context.Background(), c.ID)
	if got == nil || got.Kind != ports.TransportCommandCancel {
		t.Fatalf("cancel row = %+v", got)
	}
}

func ids(cs []ports.TransportCommand) []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.ID
	}
	return out
}

func dueOrder(t *testing.T, h CommandsHarness) {
	ctx := context.Background()
	enqueue(t, h, cmd("a", "a-attempt-1", base.Add(2*time.Second), base))
	enqueue(t, h, cmd("b", "b-attempt-1", base.Add(time.Second), base))
	enqueue(t, h, cmd("c", "c-attempt-1", base.Add(time.Second), base)) // ties on next: insertion order
	enqueue(t, h, cmd("d", "d-attempt-1", base.Add(time.Hour), base))   // not due
	enqueue(t, h, cmd("e", "e-attempt-1", base, base))
	must(t, h.Store.MarkDone(ctx, "e-attempt-1", base))
	got, err := h.Store.Due(ctx, base.Add(2*time.Second), 10)
	must(t, err)
	if want := []string{"b-attempt-1", "c-attempt-1", "a-attempt-1"}; !slices.Equal(ids(got), want) {
		t.Fatalf("Due = %v, want %v", ids(got), want)
	}
}

func dueLimit(t *testing.T, h CommandsHarness) {
	enqueue(t, h, cmd("a", "a-attempt-1", base, base))
	enqueue(t, h, cmd("b", "b-attempt-1", base.Add(time.Second), base))
	got, err := h.Store.Due(context.Background(), base.Add(time.Minute), 1)
	must(t, err)
	if want := []string{"a-attempt-1"}; !slices.Equal(ids(got), want) {
		t.Fatalf("Due(limit 1) = %v, want %v", ids(got), want)
	}
}

func reschedule(t *testing.T, h CommandsHarness) {
	ctx := context.Background()
	enqueue(t, h, cmd("t1", firstID, base, base))
	next := base.Add(4 * time.Second)
	must(t, h.Store.Reschedule(ctx, firstID, next, 3))
	got, _ := h.Store.FindByID(ctx, firstID)
	if got == nil || got.Attempts != 3 || !got.NextAttemptAt.Equal(next) || !got.CreatedAt.Equal(base) {
		t.Fatalf("after Reschedule: %+v (CreatedAt must stay %v)", got, base)
	}
	if due, _ := h.Store.Due(ctx, base.Add(time.Second), 10); len(due) != 0 {
		t.Fatalf("rescheduled row still due early: %v", ids(due))
	}
	if due, _ := h.Store.Due(ctx, next, 10); len(due) != 1 {
		t.Fatalf("rescheduled row not due at its time: %v", ids(due))
	}
}

func closing(t *testing.T, h CommandsHarness) {
	ctx := context.Background()
	enqueue(t, h, cmd("a", "a-attempt-1", base, base))
	enqueue(t, h, cmd("b", "b-attempt-1", base, base))
	must(t, h.Store.MarkDone(ctx, "a-attempt-1", base))
	must(t, h.Store.MarkFailed(ctx, "b-attempt-1", base))
	if due, _ := h.Store.Due(ctx, base.Add(time.Hour), 10); len(due) != 0 {
		t.Fatalf("closed rows still due: %v", ids(due))
	}
	// A closed row keeps its identity: the id is never re-enqueued as new.
	must(t, h.Store.Enqueue(ctx, cmd("a", "a-attempt-1", base, base)))
	if due, _ := h.Store.Due(ctx, base.Add(time.Hour), 10); len(due) != 0 {
		t.Fatalf("a closed row came back through Enqueue: %v", ids(due))
	}
}

func retract(t *testing.T, h CommandsHarness) {
	ctx := context.Background()
	now := base
	enqueue(t, h, cmd("fut", "fut-attempt-1", now.Add(time.Minute), now))
	enqueue(t, h, cmd("due", "due-attempt-1", now.Add(-time.Minute), now))
	// Boundary (RULING: equal to now counts as due, so it is NOT retractable;
	// one microsecond later is still in the future, so it is).
	enqueue(t, h, cmd("edge", "edge-attempt-1", now, now))
	enqueue(t, h, cmd("after", "after-attempt-1", now.Add(time.Microsecond), now))
	enqueue(t, h, cmd("tried", "tried-attempt-1", now.Add(time.Minute), now))
	must(t, h.Store.Reschedule(ctx, "tried-attempt-1", now.Add(time.Minute), 1))
	enqueue(t, h, cmd("done", "done-attempt-1", now.Add(time.Minute), now))
	must(t, h.Store.MarkDone(ctx, "done-attempt-1", now))

	for id, want := range map[string]bool{
		"fut-attempt-1": true, "due-attempt-1": false, "edge-attempt-1": false, "after-attempt-1": true, "tried-attempt-1": false, "done-attempt-1": false, "ghost": false,
	} {
		got, err := h.Store.Retract(ctx, id, now)
		must(t, err)
		if got != want {
			t.Errorf("Retract(%s) = %v, want %v", id, got, want)
		}
	}
	if due, _ := h.Store.Due(ctx, now.Add(time.Hour), 10); !slices.Equal(ids(due), []string{"due-attempt-1", "edge-attempt-1", "tried-attempt-1"}) {
		t.Fatalf("after retracting, due = %v, want only the due, edge and tried rows", ids(due))
	}
	if again, _ := h.Store.Retract(ctx, "fut-attempt-1", now); again {
		t.Fatal("a retracted row must not retract twice")
	}
}

func findUnknown(t *testing.T, h CommandsHarness) {
	got, err := h.Store.FindByID(context.Background(), "nope")
	if err != nil || got != nil {
		t.Fatalf("FindByID(unknown) = %v, %v; want nil, nil", got, err)
	}
}

// diffCommand names the first field two commands disagree on ("" = equal).
func diffCommand(got, want ports.TransportCommand) string {
	g, w := got.Payload, want.Payload
	checks := []struct {
		field string
		same  bool
	}{
		{"id", got.ID == want.ID}, {"task id", got.TaskID == want.TaskID}, {"kind", got.Kind == want.Kind},
		{"idempotency key", got.IdempotencyKey == want.IdempotencyKey}, {"attempts", got.Attempts == want.Attempts},
		{"request id", g.RequestID == w.RequestID}, {"container", g.ContainerID == w.ContainerID},
		{"source", g.Source == w.Source}, {"destination", g.Destination == w.Destination},
		{"purpose", g.Purpose == w.Purpose}, {"priority", g.Priority == w.Priority},
		{"payload key", g.IdempotencyKey == w.IdempotencyKey}, {"due by", g.DueBy.Equal(w.DueBy)},
		{"next attempt", got.NextAttemptAt.Equal(want.NextAttemptAt)}, {"created at", got.CreatedAt.Equal(want.CreatedAt)},
	}
	for _, c := range checks {
		if !c.same {
			return c.field
		}
	}
	return ""
}
