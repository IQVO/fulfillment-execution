package usecases

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// defaultDispatchBatch bounds one RunOnce pass when BatchSize is unset.
const defaultDispatchBatch = 10

// DispatchTransport drains the transport command outbox (plan 05b, D10):
// the dispatcher of Task 7 calls RunOnce on its poll and on every
// after-commit kick. It reads due rows, calls ports.EquipmentCommandPort
// OUTSIDE any unit of work, then applies the answer in a second unit of
// work. The same-key retry deadline is read from the persisted row
// (CreatedAt), so a restart never resets it.
type DispatchTransport struct {
	Tasks      ports.TaskRepo
	Commands   ports.TransportCommands
	Equipment  ports.EquipmentCommandPort
	Publisher  ports.EventPublisher
	Clock      ports.Clock
	Config     TransportConfig
	Kicker     ports.TransportKicker
	UnitOfWork ports.UnitOfWork
	Logger     *slog.Logger
	BatchSize  int
}

// RunOnce dispatches every command due now (up to BatchSize) and returns
// how many it processed.
func (uc *DispatchTransport) RunOnce(ctx context.Context) (int, error) {
	batch := uc.BatchSize
	if batch < 1 {
		batch = defaultDispatchBatch
	}
	due, err := uc.Commands.Due(ctx, uc.Clock.Now(), batch)
	if err != nil {
		return 0, err
	}
	for i, cmd := range due {
		var perr error
		if cmd.Kind == ports.TransportCommandCancel {
			perr = uc.dispatchCancel(ctx, cmd)
		} else {
			perr = uc.dispatchRequest(ctx, cmd)
		}
		if perr != nil {
			return i, perr
		}
	}
	return len(due), nil
}

func (uc *DispatchTransport) saga() *transportSaga {
	return &transportSaga{tasks: uc.Tasks, commands: uc.Commands, publisher: uc.Publisher, cfg: uc.Config, logger: transportLogger(uc.Logger)}
}

// dispatchRequest sends one REQUEST command. A command whose request id is
// no longer the task's CURRENT attempt (a fact moved the saga on) is closed
// without a call: RequestIDFor is only ever asked about the current attempt.
func (uc *DispatchTransport) dispatchRequest(ctx context.Context, cmd ports.TransportCommand) error {
	t, err := uc.Tasks.FindById(ctx, shared.TaskId(cmd.TaskID))
	if err != nil {
		return err
	}
	if t == nil || cmd.Payload.RequestID != t.RequestIDFor(t.Transport().Attempt) {
		return uc.close(ctx, cmd, "superseded")
	}
	answer, callErr := uc.Equipment.RequestTransport(ctx, cmd.Payload)
	enqueued := false
	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		var aerr error
		enqueued, aerr = uc.applyAnswer(ctx, cmd, answer, callErr)
		return aerr
	})
	if err == nil && enqueued && uc.Kicker != nil {
		uc.Kicker.Kick()
	}
	return err
}

// close marks a row done outside the answer path, logging why.
func (uc *DispatchTransport) close(ctx context.Context, cmd ports.TransportCommand, why string) error {
	transportLogger(uc.Logger).InfoContext(ctx, "transport command closed without a call", "reason", why, "command_id", logSafe(cmd.ID))
	return atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		return uc.Commands.MarkDone(ctx, cmd.ID, uc.Clock.Now())
	})
}

// applyAnswer turns the port's answer into state, inside the second unit of
// work: acceptance stamps the order id; a refusal ends the attempt through
// the same saga entry as the matching MFC fact; a transient error
// reschedules the SAME id and key until the persisted deadline.
func (uc *DispatchTransport) applyAnswer(ctx context.Context, cmd ports.TransportCommand, answer ports.TransportAnswer, callErr error) (bool, error) {
	now := uc.Clock.Now()
	t, err := uc.Tasks.FindById(ctx, shared.TaskId(cmd.TaskID))
	if err != nil {
		return false, err
	}
	if t == nil || cmd.Payload.RequestID != t.RequestIDFor(t.Transport().Attempt) {
		return false, uc.Commands.MarkDone(ctx, cmd.ID, now)
	}
	var outcome ports.TransportRefusedOutcomeError
	var final ports.TransportRefusedFinalError
	var enqueued bool
	switch {
	case callErr == nil:
		err = t.MarkTransportAccepted(answer.OrderID, now)
		if err == nil {
			err = uc.Tasks.Save(ctx, t)
		}
	case errors.As(callErr, &outcome):
		enqueued, err = uc.saga().rejectAttempt(ctx, t, outcome.Reason, now)
	case errors.As(callErr, &final):
		enqueued, err = uc.saga().rejectAttempt(ctx, t, final.Code, now)
	default:
		return uc.transient(ctx, cmd, t, now)
	}
	if err != nil && !isTransportStateConflict(err) {
		return false, err
	}
	// A conflict means a fact already ended or advanced this attempt: the
	// answer is stale and the row is simply closed (the saga closed it
	// already when it settled).
	return enqueued, uc.Commands.MarkDone(ctx, cmd.ID, now)
}

// transient handles a retryable failure: reschedule the SAME id/key, or —
// the window being spent — end the attempt as Failed ATTEMPT_DEADLINE.
func (uc *DispatchTransport) transient(ctx context.Context, cmd ports.TransportCommand, t *task.Task, now time.Time) (bool, error) {
	in := TransportPolicyInput{Failure: TransportFailure{Transient: true}, Attempt: t.Transport().LegAttempt(),
		SameKeyTries: cmd.Attempts + 1, AttemptStartedAt: cmd.CreatedAt, Now: now, Cfg: uc.Config.Retry}
	action := NextTransportAction(in)
	if action.Kind == RetrySameKey {
		return false, uc.Commands.Reschedule(ctx, cmd.ID, now.Add(action.After), cmd.Attempts+1)
	}
	return uc.saga().failAttempt(ctx, t, reasonAttemptDeadline, now)
}

// dispatchCancel sends one CANCEL command. A refusal is an answer, not a
// failure (MFC's facts stay authoritative): the row closes. A transient
// failure retries under the same key until the deadline, then fails the row.
func (uc *DispatchTransport) dispatchCancel(ctx context.Context, cmd ports.TransportCommand) error {
	callErr := uc.Equipment.CancelTransport(ctx, cmd.Payload.RequestID, cmd.IdempotencyKey)
	now := uc.Clock.Now()
	return atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		if callErr == nil || errors.Is(callErr, ports.ErrTransportRefusedFinal) || errors.Is(callErr, ports.ErrTransportRefusedOutcome) {
			return uc.Commands.MarkDone(ctx, cmd.ID, now)
		}
		action := NextTransportAction(TransportPolicyInput{Failure: TransportFailure{Transient: true}, Attempt: 1,
			SameKeyTries: cmd.Attempts + 1, AttemptStartedAt: cmd.CreatedAt, Now: now, Cfg: uc.Config.Retry})
		if action.Kind == RetrySameKey {
			return uc.Commands.Reschedule(ctx, cmd.ID, now.Add(action.After), cmd.Attempts+1)
		}
		return uc.Commands.MarkFailed(ctx, cmd.ID, now)
	})
}
