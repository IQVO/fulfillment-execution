package usecases_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// checkedOutAfterFirstRead answers the first FindById with the station
// occupied and every later one with the stored (empty) station: a
// CheckOutStation that lands while a walk is being formed.
type checkedOutAfterFirstRead struct {
	ports.StationRepo
	reads atomic.Int32
}

func (r *checkedOutAfterFirstRead) FindById(ctx context.Context, id shared.StationId) (*station.Station, error) {
	st, err := r.StationRepo.FindById(ctx, id)
	if err != nil || st == nil {
		return st, err
	}
	if r.reads.Add(1) == 1 {
		occupied := station.New(st.Id(), st.Capabilities())
		_ = occupied.CheckIn("worker-1")
		return occupied, nil
	}
	return st, nil
}

// The check-in rule is checked once, before the anchor is claimed (ADR
// 0071). A check-out that lands after the anchor claim is a claim-then-
// check-out: the walk still answers with the claimed anchor, never a 409
// station-not-checked-in that leaves the anchor claimed behind the caller's
// back.
func TestFormWorkBatch_CheckOutAfterTheAnchorClaimStillAnswersTheAnchor(t *testing.T) {
	now := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	fx := newBatchFixture(t, now, []pickSeed{{id: "a", cpt: now.Add(time.Hour), sku: "SKU-1", fromBin: "A-01", caps: []string{"pick"}}})
	fx.form.Stations = &checkedOutAfterFirstRead{StationRepo: fx.stations}
	fx.form.RequireCheckIn = true

	out, err := fx.form.Execute(fx.ctx, "s-1")
	if err != nil {
		t.Fatalf("a check-out after the anchor claim failed the walk: %v", err)
	}
	if out.AnchorTaskId != "a" {
		t.Fatalf("anchor = %s, want a", out.AnchorTaskId)
	}
	stored, _ := fx.tasks.FindById(fx.ctx, "a")
	if stored.Status() != task.Claimed {
		t.Fatalf("anchor status = %s, want Claimed", stored.Status())
	}
	if n := len(fx.publisher.of("TaskClaimed")); n != 1 {
		t.Fatalf("TaskClaimed published %d times, want 1", n)
	}
}
