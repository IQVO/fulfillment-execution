package task

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// ShortageReason is why a picker could not pick the requested quantity (ADR
// 0080).
type ShortageReason string

const (
	ShortageNotFound     ShortageReason = "NOT_FOUND"
	ShortageInsufficient ShortageReason = "INSUFFICIENT"
	ShortageDamaged      ShortageReason = "DAMAGED"
)

var (
	// ErrPickShortageNotAPickTask: a short pick reported on another task type.
	ErrPickShortageNotAPickTask = errors.New("task: a pick shortage applies only to PICK tasks")
	// ErrPickShortageBinRequired: the pick plan names no bin or SKU and the
	// report does not supply them.
	ErrPickShortageBinRequired = errors.New("task: binId and sku are required when the task has no pick plan naming them")
	// ErrInvalidPickShortage: the report contradicts itself or the plan.
	ErrInvalidPickShortage = errors.New("task: invalid pick shortage")
)

// PickShortageReport is what the picker says. BinId and SKU may be empty when
// the pick plan names them.
type PickShortageReport struct {
	Reason         ShortageReason
	PickedQuantity int
	BinId          string
	SKU            string
}

// PickShortage is the accepted report a SHORTED task keeps: the report with
// the bin and SKU resolved.
type PickShortage = PickShortageReport

// ReportPickShortage ends a PICK task that could not be picked in full, under
// the claim rules of Complete. The task becomes SHORTED, which is terminal.
// The bin and SKU come from the pick plan; a report that names another value
// is refused. A refused report changes nothing (an expired lease still frees
// the task, as for Complete).
func (t *Task) ReportPickShortage(stationId shared.StationId, now time.Time, r PickShortageReport) error {
	if err := t.checkCompletable(stationId, now); err != nil {
		return err
	}
	if t.taskType != Pick {
		return ErrPickShortageNotAPickTask
	}
	resolved, err := t.resolveShortage(r)
	if err != nil {
		return err
	}
	t.shortage = &resolved
	t.status = Shorted
	t.lease = nil
	return nil
}

func (t *Task) resolveShortage(r PickShortageReport) (PickShortage, error) {
	switch r.Reason {
	case ShortageNotFound, ShortageInsufficient, ShortageDamaged:
	default:
		return PickShortage{}, fmt.Errorf("%w: unknown reason %q", ErrInvalidPickShortage, r.Reason)
	}
	if r.PickedQuantity < 0 || r.PickedQuantity > math.MaxInt32 {
		return PickShortage{}, fmt.Errorf("%w: picked quantity %d is out of range", ErrInvalidPickShortage, r.PickedQuantity)
	}
	var planBin, planSKU string
	if p := t.pickPlan; p != nil {
		if r.PickedQuantity >= p.Quantity {
			return PickShortage{}, fmt.Errorf("%w: picked %d of %d planned is not short", ErrInvalidPickShortage, r.PickedQuantity, p.Quantity)
		}
		planBin, planSKU = p.FromBin, p.SKU
	}
	var err error
	if r.BinId, err = fromPlanOrReport("binId", planBin, r.BinId); err != nil {
		return PickShortage{}, err
	}
	if r.SKU, err = fromPlanOrReport("sku", planSKU, r.SKU); err != nil {
		return PickShortage{}, err
	}
	if r.BinId == "" || r.SKU == "" {
		return PickShortage{}, ErrPickShortageBinRequired
	}
	return r, nil
}

func fromPlanOrReport(field, planned, reported string) (string, error) {
	reported = strings.TrimSpace(reported)
	if planned == "" {
		return reported, nil
	}
	if reported != "" && reported != planned {
		return "", fmt.Errorf("%w: %s %q is not the planned %q", ErrInvalidPickShortage, field, reported, planned)
	}
	return planned, nil
}

// Shortage returns the accepted report of a SHORTED task, or nil. The pointer
// is the task's own: do not mutate.
func (t *Task) Shortage() *PickShortage { return t.shortage }

// WithShortage stamps the persisted report and returns the task (repository
// rehydration). The report is copied.
func (t *Task) WithShortage(s *PickShortage) *Task {
	t.shortage = nil
	if s != nil {
		cp := *s
		t.shortage = &cp
	}
	return t
}

// closed reports a terminal status: nothing may act on the task again.
func (t *Task) closed() bool { return t.status == Completed || t.status == Shorted }
