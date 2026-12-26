package usecases

import (
	"context"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/workbatch"
)

// detachBatchMember records that a task that returned to the pool left its open
// work batch (ADR 0063) and returns the events that raised: nothing when the
// task is in no open batch, WorkBatchAbandoned when it was the last open
// member. DetachMember is idempotent, so a repeated pass changes nothing.
//
// It is the one body shared by the lease-expiry sweep and the lease release
// (ADR 0075): a task that goes back to the pool for any reason keeps its batch
// in step the same way, in the caller's unit of work. A nil repository is the
// configuration without batching and does nothing.
func detachBatchMember(ctx context.Context, batches ports.WorkBatchRepo, taskId shared.TaskId, now time.Time) ([]shared.DomainEvent, error) {
	if batches == nil {
		return nil, nil
	}
	b, err := batches.FindOpenByTaskId(ctx, taskId)
	if err != nil || b == nil {
		return nil, err
	}
	if err := b.DetachMember(taskId, now); err != nil {
		// ErrBatchNotOpen cannot happen (FindOpenByTaskId returned OPEN);
		// ErrMemberNotInBatch is the batch having moved on. Both quiet.
		return nil, nil
	}
	if err := batches.Save(ctx, b); err != nil {
		return nil, err
	}
	if b.Status() == workbatch.StatusAbandoned {
		return []shared.DomainEvent{shared.NewWorkBatchAbandoned(b.Id(), b.StationId(), len(b.Members()), b.Version(), now)}, nil
	}
	return nil, nil
}
