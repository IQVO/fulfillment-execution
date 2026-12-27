package task_test

import (
	"errors"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

func claimedForShortage(t *testing.T, typ task.Type, plan *task.PickPlan) (*task.Task, time.Time) {
	t.Helper()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	tk := task.New("t-1", typ, shared.NewCPT(now.Add(time.Hour)), "wu-1", shared.NewCapabilitySet(), false, false).WithPickPlan(plan, 0)
	if err := tk.Claim("st-1", shared.NewCapabilitySet(), now, time.Minute); err != nil {
		t.Fatal(err)
	}
	return tk, now
}

func TestReportPickShortageResolvesBinAndSku(t *testing.T) {
	planned := &task.PickPlan{SKU: "SKU-1", Quantity: 5, Unit: task.PickUnitEach, FromBin: "BIN-1"}
	noBin := &task.PickPlan{SKU: "SKU-1", Quantity: 5, Unit: task.PickUnitEach}
	for name, c := range map[string]struct {
		plan             *task.PickPlan
		bin, sku         string
		wantBin, wantSKU string
	}{
		"from the plan":          {planned, "", "", "BIN-1", "SKU-1"},
		"same values reported":   {planned, " BIN-1 ", "SKU-1", "BIN-1", "SKU-1"},
		"plan without a bin":     {noBin, "BIN-9", "", "BIN-9", "SKU-1"},
		"no plan, both reported": {nil, "BIN-2", "SKU-2", "BIN-2", "SKU-2"},
	} {
		tk, now := claimedForShortage(t, task.Pick, c.plan)
		err := tk.ReportPickShortage("st-1", now, task.PickShortageReport{Reason: task.ShortageDamaged, PickedQuantity: 4, BinId: c.bin, SKU: c.sku})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		s := tk.Shortage()
		if tk.Status() != task.Shorted || tk.Lease() != nil || s.BinId != c.wantBin || s.SKU != c.wantSKU || s.PickedQuantity != 4 {
			t.Fatalf("%s: status=%s shortage=%+v", name, tk.Status(), s)
		}
	}
}

func TestReportPickShortageRefusals(t *testing.T) {
	plan := &task.PickPlan{SKU: "SKU-1", Quantity: 5, Unit: task.PickUnitEach, FromBin: "BIN-1"}
	ok := task.PickShortageReport{Reason: task.ShortageNotFound}
	with := func(f func(r *task.PickShortageReport)) task.PickShortageReport { r := ok; f(&r); return r }
	for name, c := range map[string]struct {
		typ    task.Type
		plan   *task.PickPlan
		report task.PickShortageReport
		want   error
	}{
		"not a pick":      {task.Pack, nil, ok, task.ErrPickShortageNotAPickTask},
		"unknown reason":  {task.Pick, plan, with(func(r *task.PickShortageReport) { r.Reason = "LOST" }), task.ErrInvalidPickShortage},
		"negative":        {task.Pick, plan, with(func(r *task.PickShortageReport) { r.PickedQuantity = -1 }), task.ErrInvalidPickShortage},
		"not short":       {task.Pick, plan, with(func(r *task.PickShortageReport) { r.PickedQuantity = 5 }), task.ErrInvalidPickShortage},
		"other bin":       {task.Pick, plan, with(func(r *task.PickShortageReport) { r.BinId = "BIN-2" }), task.ErrInvalidPickShortage},
		"other sku":       {task.Pick, plan, with(func(r *task.PickShortageReport) { r.SKU = "SKU-2" }), task.ErrInvalidPickShortage},
		"no plan, no bin": {task.Pick, nil, with(func(r *task.PickShortageReport) { r.SKU = "SKU-1" }), task.ErrPickShortageBinRequired},
		"no plan, no sku": {task.Pick, nil, with(func(r *task.PickShortageReport) { r.BinId = "BIN-1" }), task.ErrPickShortageBinRequired},
	} {
		tk, now := claimedForShortage(t, c.typ, c.plan)
		if err := tk.ReportPickShortage("st-1", now, c.report); !errors.Is(err, c.want) {
			t.Fatalf("%s: err = %v, want %v", name, err, c.want)
		}
		if tk.Status() != task.Claimed || tk.Shortage() != nil {
			t.Fatalf("%s: a refused report changed the task", name)
		}
	}
	tk, now := claimedForShortage(t, task.Pick, plan)
	if err := tk.ReportPickShortage("st-2", now, ok); !errors.Is(err, task.ErrNotOwner) {
		t.Fatalf("other station: %v", err)
	}
	if err := tk.ReportPickShortage("st-1", now.Add(time.Minute), ok); !errors.Is(err, task.ErrNotClaimed) {
		t.Fatalf("expired lease: %v", err)
	}
}

// SHORTED is terminal: every operation that acts on a task refuses it.
func TestShortedIsTerminal(t *testing.T) {
	tk, now := claimedForShortage(t, task.Pick, &task.PickPlan{SKU: "SKU-1", Quantity: 5, Unit: task.PickUnitEach, FromBin: "BIN-1"})
	report := task.PickShortageReport{Reason: task.ShortageNotFound}
	if err := tk.ReportPickShortage("st-1", now, report); err != nil {
		t.Fatal(err)
	}
	caps := shared.NewCapabilitySet()
	_, scanErr := tk.ConfirmPickScan("st-1", now, task.ScannedPack{}, 1)
	for name, err := range map[string]error{
		"claim":    tk.Claim("st-1", caps, now, time.Minute),
		"renew":    tk.RenewLease("st-1", now, time.Minute),
		"complete": tk.Complete("st-1", now),
		"release":  tk.ReleaseLease("st-1", now),
		"again":    tk.ReportPickShortage("st-1", now, report),
		"scan":     scanErr,
	} {
		if !errors.Is(err, task.ErrAlreadyCompleted) {
			t.Errorf("%s: err = %v, want ErrAlreadyCompleted", name, err)
		}
	}
	if tk.IsAvailable(now) || tk.ExpireLeaseIfDue(now.Add(time.Hour)) || tk.IsCPTMissed(now.Add(48*time.Hour)) {
		t.Error("a SHORTED task must be neither available, expirable nor CPT-missed")
	}
	if got, err := task.ParseStatus("SHORTED"); err != nil || got != task.Shorted {
		t.Errorf("ParseStatus = %v, %v", got, err)
	}
}
