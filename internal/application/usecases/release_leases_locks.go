package usecases

import (
	"context"
	"errors"
	"fmt"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// ErrLockOrder is returned when a use that locks several tasks (the lease
// release, CompleteTask) asks for a task lock out of ascending id order (ADR
// 0076 decisions 4 and 5). It is a refusal, never a wait: it rolls the unit of
// work back like any failure, so it cannot deadlock. The release never meets it;
// a completion can only meet it in the one race decision 5 names, and is retried.
var ErrLockOrder = errors.New("usecases: a task lock was asked for out of ascending id order")

// orderedTaskLocks is the guard the lease release and CompleteTask own over
// their row locks. FindById takes the row lock (FOR UPDATE) held to the end of
// the unit of work, so a path that changes several tasks locks every one of
// them FIRST, in ascending id order, and two such paths over overlapping sets
// can never wait on each other (ADR 0076 decisions 4 and 5).
//
// The guard is opt-in and scoped to one use: it is NOT a rule of FindById, which
// every single-task path calls. Asking again for an id already held is fine;
// asking for an id below the highest one held is ErrLockOrder, answered BEFORE
// the locking statement is sent.
type orderedTaskLocks struct {
	tasks   ports.TaskRepo
	held    map[shared.TaskId]*task.Task
	highest shared.TaskId
}

func newOrderedTaskLocks(tasks ports.TaskRepo) *orderedTaskLocks {
	return &orderedTaskLocks{tasks: tasks, held: map[shared.TaskId]*task.Task{}}
}

// lock returns the task under its row lock, or nil when it no longer exists.
func (l *orderedTaskLocks) lock(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	if t, ok := l.held[id]; ok {
		return t, nil
	}
	if id < l.highest {
		return nil, fmt.Errorf("%w: %s requested after %s", ErrLockOrder, id, l.highest)
	}
	t, err := l.tasks.FindById(ctx, id)
	if err != nil || t == nil {
		return nil, err
	}
	l.held[id] = t
	l.highest = id
	return t, nil
}
