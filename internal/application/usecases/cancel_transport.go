package usecases

import (
	"context"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// cancelKeyPrefix names a cancellation's idempotency key and command id:
// cancel-<request id> — a NEW key, never the request's own (D7, rule 6).
const cancelKeyPrefix = "cancel-"

// cancelledReason is the reason of an attempt ended by our own cancel.
const cancelledReason = "CANCELLED"

// CancelTransportForTask enqueues the cancellation of a task's in-flight
// transport (plan 05b, rule 6). It is the entry point an operator cancel or
// a lease-expiry path calls; this repo has no task-cancel use case today,
// so wiring it is a follow-up. It is fire-and-apply-answer: the CANCEL
// command is dispatched like any other, a refusal closes it, and MFC's own
// facts (TransportFailed reason CANCELLED, ...) stay authoritative for the
// task's transport state. Idempotent: the command id is deterministic.
type CancelTransportForTask struct {
	Tasks      ports.TaskRepo
	Commands   ports.TransportCommands
	Clock      ports.Clock
	Config     TransportConfig
	Kicker     ports.TransportKicker
	UnitOfWork ports.UnitOfWork
}

// Execute enqueues the CANCEL command of taskId's current request id. With
// the edge off, or no transport in flight, it does nothing.
func (uc *CancelTransportForTask) Execute(ctx context.Context, taskId shared.TaskId) error {
	if !uc.Config.Enabled() {
		return nil
	}
	t, err := uc.Tasks.FindById(ctx, taskId)
	if err != nil {
		return err
	}
	if t == nil {
		return ErrTaskNotFound
	}
	tr := t.Transport()
	if !tr.State.Active() {
		return nil
	}
	now := uc.Clock.Now()
	requestID := t.RequestIDFor(tr.Attempt)
	retracted := false
	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		var rerr error
		retracted, rerr = uc.retractUnsent(ctx, t, requestID, now)
		return rerr
	})
	if err != nil || retracted {
		return err
	}
	key := cancelKeyPrefix + requestID
	cmd := ports.TransportCommand{
		ID: key, TaskID: string(t.Id()), Kind: ports.TransportCommandCancel,
		Payload:        ports.TransportRequest{RequestID: requestID, ContainerID: tr.ContainerID, IdempotencyKey: key},
		IdempotencyKey: key, NextAttemptAt: now, CreatedAt: now,
	}
	if err := atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error { return uc.Commands.Enqueue(ctx, cmd) }); err != nil {
		return err
	}
	if uc.Kicker != nil {
		uc.Kicker.Kick()
	}
	return nil
}

// retractUnsent withdraws the current attempt's REQUEST when it is still in
// its re-mint backoff: MFC never saw that id, so there is nothing to cancel
// and the request must not go out afterwards. The attempt ends as Failed
// CANCELLED (what MFC's own fact would say), without the retry policy.
func (uc *CancelTransportForTask) retractUnsent(ctx context.Context, t *task.Task, requestID string, now time.Time) (bool, error) {
	ok, err := uc.Commands.Retract(ctx, requestID, now)
	if err != nil || !ok {
		return false, err
	}
	if err := t.MarkTransportFailed(cancelledReason, now); err != nil {
		return false, err
	}
	return true, uc.Tasks.Save(ctx, t)
}
