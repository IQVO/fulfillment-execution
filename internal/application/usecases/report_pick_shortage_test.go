package usecases_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
	"github.com/claudioed/fulfillment-execution/internal/domain/workbatch"
)

// A shorted stop leaves its batch, and the next stop's work clock starts.
func TestReportPickShortageLeavesTheWorkBatch(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	tasks, batches, publisher := memory.NewTaskRepo(), memory.NewWorkBatchRepo(), events.NewBufferedPublisher()
	seedTwoStopBatch(t, tasks, batches, now)
	uc := &usecases.ReportPickShortage{Tasks: tasks, Publisher: publisher, Clock: memory.NewFixedClock(now), Batches: batches}
	report := task.PickShortageReport{Reason: task.ShortageNotFound, BinId: "BIN-1", SKU: "SKU-1"}

	if err := uc.Execute(ctx, "t-1", "st-1", report); err != nil {
		t.Fatal(err)
	}
	next, _ := tasks.FindById(ctx, "t-2")
	if next.WorkStartedAt() == nil {
		t.Fatal("the next stop's work clock did not start")
	}
	if open, _ := batches.FindOpenByTaskId(ctx, "t-1"); open != nil {
		t.Fatal("the shorted task is still an open batch member")
	}
	if err := uc.Execute(ctx, "t-2", "st-1", report); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range publisher.Events() {
		names = append(names, e.EventName())
	}
	if got, want := strings.Join(names, ","), "PickShortReported,PickShortReported,WorkBatchAbandoned"; got != want {
		t.Fatalf("events = %s, want %s", got, want)
	}
	if err := uc.Execute(ctx, "nope", "st-1", report); !errors.Is(err, usecases.ErrTaskNotFound) {
		t.Fatalf("unknown task: %v", err)
	}
}

// seedTwoStopBatch claims two PICK tasks for st-1 and batches them.
func seedTwoStopBatch(t *testing.T, tasks *memory.TaskRepo, batches *memory.WorkBatchRepo, now time.Time) {
	t.Helper()
	ctx := context.Background()
	var members []workbatch.Member
	for _, id := range []shared.TaskId{"t-1", "t-2"} {
		tk := task.New(id, task.Pick, shared.NewCPT(now.Add(time.Hour)), "wu", shared.NewCapabilitySet(), false, false)
		if err := tk.Claim("st-1", shared.NewCapabilitySet(), now, time.Minute); err != nil {
			t.Fatal(err)
		}
		if err := tasks.Save(ctx, tk); err != nil {
			t.Fatal(err)
		}
		members = append(members, workbatch.Member{TaskId: id, Cpt: now, FromBin: "BIN-1"})
	}
	b, err := workbatch.Form("b-1", "st-1", 4, now, members, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := batches.Save(ctx, b); err != nil {
		t.Fatal(err)
	}
}
