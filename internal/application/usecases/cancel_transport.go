package usecases

import (
	"context"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// cancelKeyPrefix names a cancellation's idempotency key and command id:
// cancel-<request id> — a NEW key, never the request's own (D7, rule 6).
const cancelKeyPrefix = "cancel-"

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
