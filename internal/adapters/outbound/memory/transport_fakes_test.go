package memory_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

var t0 = time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)

// Compile-time proof the doubles satisfy the ports.
var (
	_ ports.EquipmentCommandPort = (*memory.EquipmentCommands)(nil)
	_ ports.TransportCommands    = (*memory.TransportCommands)(nil)
	_ ports.TransportKicker      = (*memory.Kicker)(nil)
)

func TestEquipmentCommands_ScriptedAnswersInOrderThenDefaultAccept(t *testing.T) {
	eq := memory.NewEquipmentCommands()
	eq.Script(ports.TransportAnswer{}, ports.TransportRefusedOutcomeError{Reason: "CONTAINER_BUSY"})
	eq.Script(ports.TransportAnswer{OrderID: "to-2"}, nil)

	_, err := eq.RequestTransport(context.Background(), ports.TransportRequest{RequestID: "t-attempt-1"})
	if !errors.Is(err, ports.ErrTransportRefusedOutcome) {
		t.Fatalf("first scripted answer must be the outcome refusal, got %v", err)
	}
	ans, err := eq.RequestTransport(context.Background(), ports.TransportRequest{RequestID: "t-attempt-2"})
	if err != nil || ans.OrderID != "to-2" {
		t.Fatalf("second scripted answer: %+v %v", ans, err)
	}
	ans, err = eq.RequestTransport(context.Background(), ports.TransportRequest{RequestID: "t-attempt-3"})
	if err != nil || ans.OrderID == "" {
		t.Fatalf("an exhausted script accepts with a generated order id, got %+v %v", ans, err)
	}
	reqs := eq.Requests()
	if len(reqs) != 3 || reqs[0].RequestID != "t-attempt-1" || reqs[2].RequestID != "t-attempt-3" {
		t.Fatalf("every call must be recorded in order, got %+v", reqs)
	}
}

func TestEquipmentCommands_RecordsCancelsAndRunsHook(t *testing.T) {
	eq := memory.NewEquipmentCommands()
	hooked := 0
	eq.OnCall = func(context.Context) { hooked++ }
	eq.ScriptCancel(ports.ErrTransportUnavailable)
	if err := eq.CancelTransport(context.Background(), "t-attempt-1", "cancel-t-attempt-1"); !errors.Is(err, ports.ErrTransportUnavailable) {
		t.Fatalf("scripted cancel error expected, got %v", err)
	}
	if err := eq.CancelTransport(context.Background(), "t-attempt-1", "cancel-t-attempt-1"); err != nil {
		t.Fatalf("exhausted cancel script accepts, got %v", err)
	}
	c := eq.Cancels()
	if len(c) != 2 || c[0].RequestID != "t-attempt-1" || c[0].Key != "cancel-t-attempt-1" {
		t.Fatalf("cancels not recorded: %+v", c)
	}
	if hooked != 2 {
		t.Fatalf("OnCall must run on every port call, ran %d", hooked)
	}
}

func cmd(id string, next time.Time) ports.TransportCommand {
	return ports.TransportCommand{ID: id, TaskID: "t", Kind: ports.TransportCommandRequest, Payload: ports.TransportRequest{RequestID: id}, IdempotencyKey: id, NextAttemptAt: next, CreatedAt: next}
}

func TestTransportCommands_DueOrderLimitAndStatus(t *testing.T) {
	s := memory.NewTransportCommands()
	ctx := context.Background()
	for _, c := range []ports.TransportCommand{cmd("b", t0.Add(time.Second)), cmd("a", t0), cmd("late", t0.Add(time.Hour))} {
		if err := s.Enqueue(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	due, _ := s.Due(ctx, t0.Add(time.Minute), 10)
	if len(due) != 2 || due[0].ID != "a" || due[1].ID != "b" {
		t.Fatalf("due must be the two ripe rows, oldest first: %+v", due)
	}
	due, _ = s.Due(ctx, t0.Add(time.Minute), 1)
	if len(due) != 1 {
		t.Fatalf("limit must be honoured: %+v", due)
	}
	if err := s.MarkDone(ctx, "a", t0); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkFailed(ctx, "b", t0); err != nil {
		t.Fatal(err)
	}
	due, _ = s.Due(ctx, t0.Add(time.Minute), 10)
	if len(due) != 0 {
		t.Fatalf("done and failed rows are never due again: %+v", due)
	}
}

func TestTransportCommands_EnqueueDuplicateIsNoopAndRescheduleKeepsCreatedAt(t *testing.T) {
	s := memory.NewTransportCommands()
	ctx := context.Background()
	first := cmd("x", t0)
	if err := s.Enqueue(ctx, first); err != nil {
		t.Fatal(err)
	}
	dup := cmd("x", t0.Add(time.Hour))
	if err := s.Enqueue(ctx, dup); err != nil {
		t.Fatalf("a duplicate id is a no-op, not an error: %v", err)
	}
	if err := s.Reschedule(ctx, "x", t0.Add(2*time.Second), 1); err != nil {
		t.Fatal(err)
	}
	got, err := s.FindByID(ctx, "x")
	if err != nil || got == nil {
		t.Fatalf("FindByID: %v %v", got, err)
	}
	if !got.CreatedAt.Equal(t0) {
		t.Fatalf("the first enqueue wins and CreatedAt (the deadline start) survives a reschedule, got %v", got.CreatedAt)
	}
	if got.Attempts != 1 || !got.NextAttemptAt.Equal(t0.Add(2*time.Second)) {
		t.Fatalf("reschedule must record tries and next time: %+v", got)
	}
	if missing, _ := s.FindByID(ctx, "nope"); missing != nil {
		t.Fatalf("an absent id is nil, got %+v", missing)
	}
}

func TestKicker_CountsKicks(t *testing.T) {
	k := memory.NewKicker()
	k.Kick()
	k.Kick()
	if k.Count() != 2 {
		t.Fatalf("expected 2 kicks, got %d", k.Count())
	}
}

func TestTransportCommands_RetractClosesOnlyAnUnsentFutureRow(t *testing.T) {
	ctx := context.Background()
	s := memory.NewTransportCommands()
	_ = s.Enqueue(ctx, ports.TransportCommand{ID: "future", NextAttemptAt: t0.Add(time.Minute), CreatedAt: t0})
	_ = s.Enqueue(ctx, ports.TransportCommand{ID: "due", NextAttemptAt: t0, CreatedAt: t0})
	_ = s.Enqueue(ctx, ports.TransportCommand{ID: "tried", NextAttemptAt: t0.Add(time.Minute), Attempts: 1, CreatedAt: t0})
	for id, want := range map[string]bool{"future": true, "due": false, "tried": false, "ghost": false} {
		got, err := s.Retract(ctx, id, t0)
		if err != nil || got != want {
			t.Errorf("%s: want %v, got %v %v", id, want, got, err)
		}
	}
	if s.StatusOf("future") != memory.StatusFailed || s.StatusOf("due") != memory.StatusPending {
		t.Fatalf("only the unsent future row is closed")
	}
	if again, _ := s.Retract(ctx, "future", t0); again {
		t.Fatalf("a closed row is not retracted twice")
	}
}
