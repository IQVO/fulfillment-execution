package usecases

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"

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
// how many it processed without error. One poison row must never starve
// the rows behind it: a row whose dispatch fails is logged, quarantined
// (see quarantine) and the pass goes on; the failures are returned joined
// so the caller's loop can log them. A cancelled context ends the pass
// without touching the row it interrupted (a stop is not poison).
func (uc *DispatchTransport) RunOnce(ctx context.Context) (int, error) {
	batch := uc.BatchSize
	if batch < 1 {
		batch = defaultDispatchBatch
	}
	due, err := uc.Commands.Due(ctx, uc.Clock.Now(), batch)
	if err != nil {
		return 0, err
	}
	var errs []error
	processed := 0
	for _, cmd := range due {
		perr := uc.dispatchOne(ctx, cmd)
		if perr == nil {
			processed++
			continue
		}
		errs = append(errs, fmt.Errorf("transport command %s: %w", logSafe(cmd.ID), perr))
		if ctx.Err() != nil {
			break
		}
		if qerr := uc.quarantine(ctx, cmd, perr); qerr != nil {
			errs = append(errs, fmt.Errorf("quarantine transport command %s: %w", logSafe(cmd.ID), qerr))
		}
	}
	return processed, errors.Join(errs...)
}

func (uc *DispatchTransport) dispatchOne(ctx context.Context, cmd ports.TransportCommand) error {
	if cmd.Kind == ports.TransportCommandCancel {
		return uc.dispatchCancel(ctx, cmd)
	}
	return uc.dispatchRequest(ctx, cmd)
}

// poisonBackoffMax caps the wait before a failing row is looked at again.
const poisonBackoffMax = 30 * time.Second

// quarantine takes a row whose dispatch failed out of the front of the queue:
// it is rescheduled with a doubling wait (1 s, 2 s ... 30 s) counting the
// failure, so the same id and key are tried again and MFC's idempotency
// makes a replay harmless. Once the row is older than the attempt deadline
// (measured from its persisted CreatedAt) it is closed FAILED and logged at
// ERROR instead of being retried forever. A REQUEST row closed FAILED ends
// the saga, so the closure and TaskTransportExhausted are ONE unit of work
// (P5b-R6); a CANCEL row has no saga to escalate and is only closed.
func (uc *DispatchTransport) quarantine(ctx context.Context, cmd ports.TransportCommand, cause error) error {
	now := uc.Clock.Now()
	spent := !now.Before(cmd.CreatedAt.Add(uc.Config.Retry.AttemptDeadline))
	transportLogger(uc.Logger).ErrorContext(ctx, "transport command failed to dispatch, quarantined",
		"command_id", logSafe(cmd.ID), "task_id", logSafe(cmd.TaskID), "kind", string(cmd.Kind),
		"attempts", cmd.Attempts+1, "closed", spent, "error", logSafe(errdesc.Safe(cause)))
	if spent && cmd.Kind == ports.TransportCommandRequest {
		if err := atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error { return uc.exhaustRow(ctx, cmd, now, cause) }); err == nil {
			return nil
		}
		// The task could not be read or saved: never close the row FAILED without the event.
		return atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
			return uc.Commands.Reschedule(ctx, cmd.ID, now.Add(poisonBackoffMax), cmd.Attempts+1)
		})
	}
	return atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		if spent {
			return uc.Commands.MarkFailed(ctx, cmd.ID, now)
		}
		wait := poisonBackoffMax
		if cmd.Attempts < 5 {
			wait = min(time.Second<<cmd.Attempts, poisonBackoffMax)
		}
		return uc.Commands.Reschedule(ctx, cmd.ID, now.Add(wait), cmd.Attempts+1)
	})
}

// reasonDispatchFailed is the exhaustion reason of a REQUEST row quarantined past its deadline.
const reasonDispatchFailed = "DISPATCH_FAILED"

// exhaustRow closes a spent REQUEST row FAILED and, if the row is still the
// task's CURRENT attempt in an active transport state, ends the attempt as
// Failed and publishes TaskTransportExhausted (saga.stall). A terminal state
// means a fact or the saga already ended the attempt (and published): no
// second event.
func (uc *DispatchTransport) exhaustRow(ctx context.Context, cmd ports.TransportCommand, now time.Time, cause error) error {
	t, readErr := uc.Tasks.FindById(ctx, shared.TaskId(cmd.TaskID))
	if err := uc.Commands.MarkFailed(ctx, cmd.ID, now); err != nil {
		return err
	}
	if readErr != nil {
		// The task row is unreadable (the usual poison): the aggregate can not
		// be moved, but the operators are still told, from the row alone.
		_, attempt, _ := parseTransportRequestID(cmd.Payload.RequestID)
		detail := logSafe(errdesc.Safe(cause) + "; task unreadable: " + errdesc.Safe(readErr))
		return uc.Publisher.Publish(ctx, shared.NewTaskTransportExhausted(shared.TaskId(cmd.TaskID), "", cmd.Payload.ContainerID,
			attempt, cmd.Payload.RequestID, reasonDispatchFailed, detail, now))
	}
	if t == nil || cmd.Payload.RequestID != t.RequestIDFor(t.Transport().Attempt) {
		return nil
	}
	if err := t.MarkTransportFailed(reasonDispatchFailed, now); err != nil {
		if isTransportStateConflict(err) {
			return nil
		}
		return err
	}
	return uc.saga().stall(ctx, t, TransportAction{Kind: Stall, Reason: reasonDispatchFailed, Detail: logSafe(errdesc.Safe(cause))}, now)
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
