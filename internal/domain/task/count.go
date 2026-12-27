package task

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// Count is the task type of a blind bin count (ADR 0081): inventory-storage
// raises a count task, wes-work-planning releases it on the COUNT process
// path, and the operator reports what is in the bin. It is created only from
// released work, never through POST /tasks.
const Count Type = "COUNT"

// MaxCountTaskIdLen bounds the count task id, published as
// TaskCompleted.count_ref.
const MaxCountTaskIdLen = 200

var (
	// ErrInvalidCountWork: the released count block is incomplete.
	ErrInvalidCountWork = errors.New("task: invalid count work")
	// ErrCountConfirmationRequired: a COUNT task was completed without the
	// counted quantity.
	ErrCountConfirmationRequired = errors.New("task: a COUNT task completes only with the counted quantity")
	// ErrInvalidCountConfirmation: the confirmation is unusable.
	ErrInvalidCountConfirmation = errors.New("task: invalid count confirmation")
)

// CountWork is what a COUNT task asks for. It holds no expected quantity, so
// the count is blind. SKU is empty when the whole bin is to be counted.
type CountWork struct {
	CountTaskId string
	Bin         string
	SKU         string
	Reason      string
}

// NewCountWork validates and builds the work. Every string is trimmed; the
// reason is passed through as inventory-storage sent it.
func NewCountWork(countTaskId, bin, sku, reason string) (CountWork, error) {
	c := CountWork{
		CountTaskId: strings.TrimSpace(countTaskId),
		Bin:         strings.TrimSpace(bin),
		SKU:         strings.TrimSpace(sku),
		Reason:      strings.TrimSpace(reason),
	}
	if c.CountTaskId == "" || len(c.CountTaskId) > MaxCountTaskIdLen {
		return CountWork{}, fmt.Errorf("%w: count_task_id must be 1 to %d characters", ErrInvalidCountWork, MaxCountTaskIdLen)
	}
	if c.Bin == "" {
		return CountWork{}, fmt.Errorf("%w: bin is required", ErrInvalidCountWork)
	}
	return c, nil
}

// NewCountTask creates a Pending COUNT task.
func NewCountTask(id shared.TaskId, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, work CountWork) *Task {
	return New(id, Count, cpt, orderRef, required, false, false).WithCount(&work, nil)
}

// CompleteCount finishes a COUNT task with the counted quantity (0 is an empty
// bin), under the claim rules of Complete. scannedBin is optional and must
// equal the task's bin.
func (t *Task) CompleteCount(stationId shared.StationId, now time.Time, c RelocationConfirmation) error {
	if err := t.checkCompletable(stationId, now); err != nil {
		return err
	}
	if t.count == nil {
		return fmt.Errorf("%w: not a COUNT task", ErrInvalidCountConfirmation)
	}
	if c.CountedQuantity == nil {
		return ErrCountConfirmationRequired
	}
	counted := *c.CountedQuantity
	if counted < 0 || counted > math.MaxInt32 {
		return fmt.Errorf("%w: counted quantity %d is out of range", ErrInvalidCountConfirmation, counted)
	}
	if c.Quantity != 0 || c.ToBin != "" {
		return fmt.Errorf("%w: quantity and toBin do not apply to a count", ErrInvalidCountConfirmation)
	}
	if scanned := strings.TrimSpace(c.FromBin); scanned != "" && scanned != t.count.Bin {
		return fmt.Errorf("%w: scanned bin %q differs from the task's %q", ErrInvalidCountConfirmation, scanned, t.count.Bin)
	}
	t.countedQuantity = &counted
	t.finish()
	return nil
}

// Count returns the work of a COUNT task, or nil. The pointer is the task's
// own: do not mutate.
func (t *Task) Count() *CountWork { return t.count }

// CountedQuantity returns what the operator counted, or nil until the task is
// completed.
func (t *Task) CountedQuantity() *int { return t.countedQuantity }

// WithCount stamps the work and, for a completed task, the counted quantity
// (creation and repository rehydration). Both are copied.
func (t *Task) WithCount(work *CountWork, counted *int) *Task {
	t.count, t.countedQuantity = nil, nil
	if work != nil {
		cp := *work
		t.count = &cp
	}
	if counted != nil {
		cp := *counted
		t.countedQuantity = &cp
	}
	return t
}
