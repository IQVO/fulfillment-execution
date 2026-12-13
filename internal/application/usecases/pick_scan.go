package usecases

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared/gs1"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// ErrUnknownGTIN is returned by ConfirmPickScan when the scanned GTIN is not
// in the local PackView (never declared by product-master).
var ErrUnknownGTIN = errors.New("usecases: scanned GTIN is not a known pack level")

// ErrInvalidScannedGTIN is returned when the scanned text is not a valid GTIN
// (length, digits, mod-10 check digit, variable measure). It wraps the gs1
// error so callers can still inspect the cause.
var ErrInvalidScannedGTIN = errors.New("usecases: scanned GTIN is invalid")

// PickScanResult is what one accepted scan did: the eaches it added and the
// eaches confirmed so far against the planned quantity.
type PickScanResult struct {
	ScannedGTIN  string
	SKU          string
	Level        task.PackLevel
	AddedEaches  int
	PickedEaches int
	Planned      int
}

// ConfirmPickScan confirms one scan of a PICK task (ADR 0054): the GTIN is
// resolved against the LOCAL PackView (no call to product-master), must
// identify the task's SKU at the task's pick unit, and adds count eaches (an
// EACH pick) or count x unitsPerPack eaches (a CASE pick). Quantities stay in
// eaches; the confirm-pick completion (POST /tasks/{id}/completions) and its
// TaskCompleted are unchanged. A rejected scan changes nothing and publishes
// nothing; an accepted scan raises exactly one ItemPicked (ADR 0069), saved and
// published in the same unit of work.
type ConfirmPickScan struct {
	Tasks ports.TaskRepo
	Packs ports.PackViewLookup
	Clock ports.Clock
	// Publisher receives the scan's ItemPicked after the task is saved,
	// inside the scan's unit of work (ADR 0069). Nil publishes nothing.
	Publisher  ports.EventPublisher
	UnitOfWork ports.UnitOfWork
}

// Execute applies one scan of gtin x count by stationId on taskId.
func (uc *ConfirmPickScan) Execute(ctx context.Context, taskId shared.TaskId, stationId shared.StationId, gtin string, count int) (PickScanResult, error) {
	parsed, err := gs1.ParseGTIN(strings.TrimSpace(gtin))
	if err == nil {
		err = gs1.RejectVariableMeasure(parsed)
	}
	if err != nil {
		return PickScanResult{}, fmt.Errorf("%w: %w", ErrInvalidScannedGTIN, err)
	}
	var res PickScanResult
	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		t, err := uc.Tasks.FindById(ctx, taskId)
		if err != nil {
			return err
		}
		if t == nil {
			return ErrTaskNotFound
		}
		rec, ok, err := uc.Packs.FindByGTIN(ctx, parsed.String())
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("%w: %s", ErrUnknownGTIN, parsed.String())
		}
		now := uc.Clock.Now()
		added, err := t.ConfirmPickScan(stationId, now, task.ScannedPack{
			GTIN: rec.GTIN, SKU: rec.SKU, Level: rec.Level, UnitsPerPack: rec.UnitsPerPack,
		}, count)
		if err != nil {
			return err
		}
		if err := uc.Tasks.Save(ctx, t); err != nil {
			return err
		}
		res = PickScanResult{ScannedGTIN: rec.GTIN, SKU: rec.SKU, Level: rec.Level, AddedEaches: added,
			PickedEaches: t.PickedEaches(), Planned: t.PickPlan().Quantity}
		if uc.Publisher == nil {
			return nil
		}
		return uc.Publisher.Publish(ctx, shared.NewItemPickedScan(taskId, now, shared.ItemPickedScan{
			SKU: res.SKU, GTIN: res.ScannedGTIN, Level: string(res.Level),
			AddedEaches: res.AddedEaches, PickedEaches: res.PickedEaches, PlannedEaches: res.Planned,
		}))
	})
	return res, err
}
