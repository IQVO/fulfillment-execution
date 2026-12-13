package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/packview"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// These tests pin ADR 0069: ConfirmPickScan raises exactly one ItemPicked per
// ACCEPTED scan, inside the scan's unit of work, and nothing for a rejected
// scan. CompleteTask raises no item-level fact.

const (
	scanEachGTIN = "00012345678905"
	scanCaseGTIN = "12345600002104"
	scanStation  = shared.StationId("st-scan")
)

type scanRig struct {
	tasks     *memory.TaskRepo
	packs     *packview.MemoryStore
	publisher *recordingPublisher
	uow       *recordingUnitOfWork
	clock     *memory.FixedClock
	uc        *usecases.ConfirmPickScan
}

// newScanRig seeds a PICK task "pick-1" of SKU-1 (planned eaches of unit)
// claimed by scanStation, and both GTINs in the PackView (CASE = 12 per pack).
func newScanRig(t *testing.T, unit string, planned int) *scanRig {
	t.Helper()
	ctx := context.Background()
	r := &scanRig{
		tasks: memory.NewTaskRepo(), packs: packview.NewMemoryStore(), publisher: &recordingPublisher{},
		uow: &recordingUnitOfWork{}, clock: memory.NewFixedClock(epoch),
	}
	for _, rec := range []ports.PackRecord{
		{GTIN: scanEachGTIN, SKU: "SKU-1", Level: task.PackLevelEach, UnitsPerPack: 1, Version: 1, EffectiveFrom: epoch},
		{GTIN: scanCaseGTIN, SKU: "SKU-1", Level: task.PackLevelCase, UnitsPerPack: 12, Version: 1, EffectiveFrom: epoch},
		{GTIN: "00012345678912", SKU: "SKU-OTHER", Level: task.PackLevelEach, UnitsPerPack: 1, Version: 1, EffectiveFrom: epoch},
	} {
		if _, err := r.packs.UpsertIfNewer(ctx, rec); err != nil {
			t.Fatalf("seed pack: %v", err)
		}
	}
	plan, err := task.NewPickPlan("SKU-1", planned, unit, "", "BIN-1")
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	pick := task.New("pick-1", task.Pick, shared.NewCPT(epoch.Add(time.Hour)), "order-1", shared.NewCapabilitySet("pick"), false, false).
		WithPickPlan(&plan, 0)
	if err := pick.Claim(scanStation, shared.NewCapabilitySet("pick"), epoch, time.Hour); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := r.tasks.Save(ctx, pick); err != nil {
		t.Fatalf("save: %v", err)
	}
	r.uc = &usecases.ConfirmPickScan{Tasks: r.tasks, Packs: r.packs, Publisher: r.publisher, Clock: r.clock, UnitOfWork: r.uow}
	return r
}

func TestConfirmPickScan_AcceptedScanPublishesOneItemPickedWithTheScan(t *testing.T) {
	r := newScanRig(t, "EACH", 6)
	if _, err := r.uc.Execute(context.Background(), "pick-1", scanStation, scanEachGTIN, 2); err != nil {
		t.Fatalf("scan: %v", err)
	}
	got := r.publisher.of("ItemPicked")
	if len(got) != 1 || len(r.publisher.events) != 1 {
		t.Fatalf("published %d events (%d ItemPicked), want exactly 1 ItemPicked", len(r.publisher.events), len(got))
	}
	ev := got[0].(shared.ItemPicked)
	want := shared.ItemPickedScan{SKU: "SKU-1", GTIN: scanEachGTIN, Level: "EACH", AddedEaches: 2, PickedEaches: 2, PlannedEaches: 6}
	if ev.TaskId != "pick-1" || ev.Scan == nil || *ev.Scan != want || !ev.OccurredAt().Equal(epoch) {
		t.Fatalf("ItemPicked = %+v (scan %+v), want task pick-1, scan %+v at %v", ev, ev.Scan, want, epoch)
	}
	// A second scan is a second occurrence carrying the running total.
	if _, err := r.uc.Execute(context.Background(), "pick-1", scanStation, scanEachGTIN, 1); err != nil {
		t.Fatalf("scan 2: %v", err)
	}
	got = r.publisher.of("ItemPicked")
	if len(got) != 2 || got[1].(shared.ItemPicked).Scan.PickedEaches != 3 {
		t.Fatalf("second scan: %d events, last %+v", len(got), got[len(got)-1])
	}
}

func TestConfirmPickScan_CaseScanCarriesCountTimesUnitsPerPackEaches(t *testing.T) {
	r := newScanRig(t, "CASE", 36)
	if _, err := r.uc.Execute(context.Background(), "pick-1", scanStation, scanCaseGTIN, 2); err != nil {
		t.Fatalf("scan: %v", err)
	}
	got := r.publisher.of("ItemPicked")
	if len(got) != 1 {
		t.Fatalf("published %d ItemPicked, want 1", len(got))
	}
	want := shared.ItemPickedScan{SKU: "SKU-1", GTIN: scanCaseGTIN, Level: "CASE", AddedEaches: 24, PickedEaches: 24, PlannedEaches: 36}
	if s := got[0].(shared.ItemPicked).Scan; s == nil || *s != want {
		t.Fatalf("scan = %+v, want %+v", s, want)
	}
}

func TestConfirmPickScan_PublishesInsideTheScansUnitOfWork(t *testing.T) {
	r := newScanRig(t, "EACH", 6)
	sp := &scopedPublisher{}
	r.uc.Publisher = sp
	if _, err := r.uc.Execute(context.Background(), "pick-1", scanStation, scanEachGTIN, 1); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !sp.allInScope() || len(sp.names) != 1 || r.uow.opened != 1 || r.uow.committed != 1 {
		t.Fatalf("publish in scope=%v names=%v uow opened=%d committed=%d", sp.inScope, sp.names, r.uow.opened, r.uow.committed)
	}
}

func TestConfirmPickScan_RejectedScansPublishNothing(t *testing.T) {
	tests := []struct {
		name    string
		unit    string
		planned int
		station shared.StationId
		gtin    string
		count   int
		after   func(*scanRig) // mutate the rig before scanning
		want    error
	}{
		{name: "invalid GTIN text", unit: "EACH", planned: 6, station: scanStation, gtin: "123", count: 1, want: usecases.ErrInvalidScannedGTIN},
		{name: "unknown GTIN", unit: "EACH", planned: 6, station: scanStation, gtin: "00012345678929", count: 1, want: usecases.ErrUnknownGTIN},
		{name: "other SKU", unit: "EACH", planned: 6, station: scanStation, gtin: "00012345678912", count: 1, want: task.ErrScanSkuMismatch},
		{name: "level mismatch", unit: "EACH", planned: 24, station: scanStation, gtin: scanCaseGTIN, count: 1, want: task.ErrScanLevelMismatch},
		{name: "over quantity", unit: "EACH", planned: 2, station: scanStation, gtin: scanEachGTIN, count: 3, want: task.ErrPickOverQuantity},
		{name: "count below one", unit: "EACH", planned: 2, station: scanStation, gtin: scanEachGTIN, count: 0, want: task.ErrInvalidScanCount},
		{name: "wrong station", unit: "EACH", planned: 6, station: "st-other", gtin: scanEachGTIN, count: 1, want: task.ErrNotOwner},
		{name: "expired lease", unit: "EACH", planned: 6, station: scanStation, gtin: scanEachGTIN, count: 1,
			after: func(r *scanRig) { r.clock.Set(epoch.Add(2 * time.Hour)) }, want: task.ErrNotClaimed},
		{name: "unknown task", unit: "EACH", planned: 6, station: scanStation, gtin: scanEachGTIN, count: 1,
			after: func(r *scanRig) { r.tasks = memory.NewTaskRepo(); r.uc.Tasks = r.tasks }, want: usecases.ErrTaskNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newScanRig(t, tt.unit, tt.planned)
			if tt.after != nil {
				tt.after(r)
			}
			_, err := r.uc.Execute(context.Background(), "pick-1", tt.station, tt.gtin, tt.count)
			if !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
			if n := len(r.publisher.events); n != 0 {
				t.Fatalf("a rejected scan published %d events, want 0", n)
			}
		})
	}
}

func TestConfirmPickScan_PublishErrorRollsTheScanBack(t *testing.T) {
	r := newScanRig(t, "EACH", 6)
	r.uc.Publisher = &errPublisher{fail: true}
	_, err := r.uc.Execute(context.Background(), "pick-1", scanStation, scanEachGTIN, 1)
	if !errors.Is(err, errFake) {
		t.Fatalf("err = %v, want the publish failure", err)
	}
	if r.uow.rolledBack != 1 || r.uow.committed != 0 {
		t.Fatalf("uow rolledBack=%d committed=%d, want 1/0", r.uow.rolledBack, r.uow.committed)
	}
}

func TestConfirmPickScan_NilPublisherStillConfirmsTheScan(t *testing.T) {
	r := newScanRig(t, "EACH", 6)
	r.uc.Publisher = nil
	res, err := r.uc.Execute(context.Background(), "pick-1", scanStation, scanEachGTIN, 4)
	if err != nil || res.PickedEaches != 4 {
		t.Fatalf("res=%+v err=%v, want 4 picked and no error", res, err)
	}
}

func TestCompleteTask_RaisesNoItemPicked(t *testing.T) {
	r := newScanRig(t, "EACH", 2)
	if _, err := r.uc.Execute(context.Background(), "pick-1", scanStation, scanEachGTIN, 2); err != nil {
		t.Fatalf("scan: %v", err)
	}
	complete := &usecases.CompleteTask{Tasks: r.tasks, Publisher: r.publisher, Clock: r.clock, UnitOfWork: r.uow}
	if err := complete.Execute(context.Background(), "pick-1", scanStation); err != nil {
		t.Fatalf("complete: %v", err)
	}
	if n := len(r.publisher.of("ItemPicked")); n != 1 {
		t.Fatalf("ItemPicked count = %d, want 1 (the scan's; CompleteTask adds none)", n)
	}
	if n := len(r.publisher.of("TaskCompleted")); n != 1 {
		t.Fatalf("TaskCompleted count = %d, want 1", n)
	}
}
