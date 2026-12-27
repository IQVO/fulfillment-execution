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

// Migration 0034: a SHORTED task round-trips with its report (ADR 0080) and
// is no longer open to the pool.
func TestTaskRepo_ShortageRoundTrip(t *testing.T) {
	pool := newPool(t)
	ctx := context.Background()
	repo := postgres.NewTaskRepo(pool)
	now := time.Now().UTC().Truncate(time.Microsecond)
	tk := task.New("short-1", task.Pick, shared.NewCPT(now.Add(-time.Hour)), "wu-short", shared.NewCapabilitySet(), false, false)
	if err := tk.Claim("st-1", shared.NewCapabilitySet(), now, time.Minute); err != nil {
		t.Fatal(err)
	}
	report := task.PickShortageReport{Reason: task.ShortageDamaged, PickedQuantity: 0, BinId: "BIN-1", SKU: "SKU-1"}
	if err := tk.ReportPickShortage("st-1", now, report); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, tk); err != nil {
		t.Fatal(err)
	}
	got, err := repo.FindById(ctx, "short-1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status() != task.Shorted || got.Shortage() == nil || *got.Shortage() != report {
		t.Fatalf("got %s %+v", got.Status(), got.Shortage())
	}
	open, err := repo.FindOpenPastCPT(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range open {
		if o.Id() == "short-1" {
			t.Fatal("a SHORTED task is returned as open past its CPT")
		}
	}
}
