//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// Migration 0036: a COUNT task round-trips with its work and a zero result
// (ADR 0081).
func TestTaskRepo_CountRoundTrip(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	repo := postgres.NewTaskRepo(pool)
	now := time.Now().UTC().Truncate(time.Microsecond)
	work := task.CountWork{CountTaskId: "ct-1", Bin: "BIN-1", Reason: "MANUAL"}
	tk := task.NewCountTask("count-1", shared.NewCPT(now.Add(time.Hour)), "count-ct-1", shared.NewCapabilitySet(), work)
	save := func() *task.Task {
		t.Helper()
		if err := repo.Save(ctx, tk); err != nil {
			t.Fatal(err)
		}
		got, err := repo.FindById(ctx, "count-1")
		if err != nil {
			t.Fatal(err)
		}
		if got.Type() != task.Count || got.Count() == nil || *got.Count() != work {
			t.Fatalf("got %s %+v", got.Type(), got.Count())
		}
		return got
	}
	if got := save(); got.CountedQuantity() != nil {
		t.Fatalf("counted before completion: %d", *got.CountedQuantity())
	}
	if err := tk.Claim("st-1", shared.NewCapabilitySet(), now, time.Minute); err != nil {
		t.Fatal(err)
	}
	zero := 0
	if err := tk.CompleteCount("st-1", now, task.RelocationConfirmation{CountedQuantity: &zero}); err != nil {
		t.Fatal(err)
	}
	if got := save(); got.CountedQuantity() == nil || *got.CountedQuantity() != 0 {
		t.Fatalf("counted = %v", got.CountedQuantity())
	}
}
