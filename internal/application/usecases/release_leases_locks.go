package usecases

import (
	"context"
	"errors"
	"fmt"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// ErrLockOrder is returned when the lease release asks for a task lock out of
// ascending id order (ADR 0076 decision 4). It is a programming error, never a
// runtime condition: it rolls the unit of work back like any failure.
var ErrLockOrder = errors.New("usecases: the lease release asked for a task lock out of ascending id order")

// orderedTaskLocks is the guard the lease release owns over its own row locks.
// FindById takes the row lock (FOR UPDATE) held to the end of the unit of work,
// so the release locks every task it will change FIRST, in ascending id order,
// and two releases over overlapping sets can never wait on each other.
//
// The guard is opt-in and scoped to one release: it is NOT a rule of FindById,
// because CompleteTask legitimately locks in a batch's stop order. Asking again
// for an id already held is fine; asking for an id below the highest one held
// is ErrLockOrder, answered BEFORE the locking statement is sent.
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
