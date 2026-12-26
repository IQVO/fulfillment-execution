package usecases

import (
	"context"
	"slices"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// lockCompletion takes the row locks of a completion (ADR 0076 decision 5) and
// returns the guard that holds them with the locked task, nil when it does not
// exist.
//
// Every path that locks more than one task locks them in ascending task id and
// takes the batch row after the task rows; the lease release does, and this is
// how a completion obeys it. Completing a batch member also starts the NEXT
// open member's work clock, and the next member in stop order may have a lower
// id than the completed one, so the next member cannot be locked after the
// completed task without crossing a release that holds the lower id and wants
// the higher.
//
// So the batch is read once WITHOUT a lock, before any lock. A batch's members
// are fixed when it forms and a member never reopens: the members open at that
// read are a superset of whoever can be the next stop once the locks are held.
// The completed task and all of them are locked in one ascending pass, through
// the same guard as the release; the batch is then read again (completeBatchMember)
// and the next member it names is always one already held.
func (uc *CompleteTask) lockCompletion(ctx context.Context, taskId shared.TaskId) (*orderedTaskLocks, *task.Task, error) {
	ids := []shared.TaskId{taskId}
	if uc.Batches != nil {
		b, err := uc.Batches.FindOpenByTaskId(ctx, taskId)
		if err != nil {
			return nil, nil, err
		}
		if b != nil {
			for _, m := range b.OpenMembers() {
				ids = append(ids, m.TaskId)
			}
		}
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)

	locks := newOrderedTaskLocks(uc.Tasks)
	var completed *task.Task
	for _, id := range ids {
		t, err := locks.lock(ctx, id)
		if err != nil {
			return nil, nil, err
		}
		if id == taskId {
			completed = t
		}
	}
	return locks, completed, nil
}
