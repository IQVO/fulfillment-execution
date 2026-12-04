package usecases

import (
	"context"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// GetQueueDepth is a read model projecting how much unstarted work sits in
// a given task-type queue.
type GetQueueDepth struct {
	Tasks ports.TaskRepo
}

// Execute returns the count of the type's unstarted backlog: Pending plus
// AwaitingContainer tasks (plan 05b ruling P5b-R2 — a task waiting for its
// container is not claimable yet, but it is still work queued for the
// type). The repository counts one status per call, so the two counts are
// summed.
func (uc *GetQueueDepth) Execute(ctx context.Context, taskType task.Type) (int, error) {
	pending, err := uc.Tasks.CountByTypeAndStatus(ctx, taskType, task.Pending)
	if err != nil {
		return 0, err
	}
	awaiting, err := uc.Tasks.CountByTypeAndStatus(ctx, taskType, task.AwaitingContainer)
	if err != nil {
		return 0, err
	}
	return pending + awaiting, nil
}
