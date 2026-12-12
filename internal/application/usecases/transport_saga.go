package usecases

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// transportSaga is the ONE place an attempt's end is turned into what
// happens next (D7): the synchronous 422 answer, the asynchronous
// TransportRejected fact, a TransportFailed fact and a spent same-key
// window all call rejectAttempt/failAttempt, so the same outcome takes the
// same code path however it arrives. Every method runs inside the caller's
// unit of work.
type transportSaga struct {
	tasks     ports.TaskRepo
	commands  ports.TransportCommands
	publisher ports.EventPublisher
	cfg       TransportConfig
	logger    *slog.Logger
}

// requestIDAttemptSep separates the task id from the attempt number in a
// transport_request_id (<taskId>-attempt-<n>, P4-R21).
const requestIDAttemptSep = "-attempt-"

// parseTransportRequestID splits <taskId>-attempt-<n>; ok is false for any
// other shape.
func parseTransportRequestID(id string) (taskID string, attempt int, ok bool) {
	i := strings.LastIndex(id, requestIDAttemptSep)
	if i <= 0 {
		return "", 0, false
	}
	n, err := strconv.Atoi(id[i+len(requestIDAttemptSep):])
	if err != nil || n < 1 {
		return "", 0, false
	}
	return id[:i], n, true
}

// isTransportStateConflict reports whether err is the aggregate refusing a
// transition because the fact or answer does not fit the current state —
// the logged-skip class, never an error path.
func isTransportStateConflict(err error) bool {
	return errors.Is(err, task.ErrNoActiveTransport) || errors.Is(err, task.ErrTransportTerminal) || errors.Is(err, task.ErrTransportActive)
}

// rejectAttempt ends the current attempt as Rejected (the OUTCOME or FINAL
// refusal, synchronous or by fact) and applies the policy.
func (s *transportSaga) rejectAttempt(ctx context.Context, t *task.Task, code string, now time.Time) (bool, error) {
	arrived := t.Transport().State == task.TransportArrivedAtStation
	if err := t.MarkTransportRejected(code, now); err != nil {
		return false, err
	}
	return s.settle(ctx, t, TransportFailure{Code: code}, arrived, now)
}

// failAttempt ends the current attempt as Failed (a TransportFailed fact,
// or a spent same-key window) and applies the policy.
func (s *transportSaga) failAttempt(ctx context.Context, t *task.Task, code string, now time.Time) (bool, error) {
	arrived := t.Transport().State == task.TransportArrivedAtStation
	if err := t.MarkTransportFailed(code, now); err != nil {
		return false, err
	}
	return s.settle(ctx, t, TransportFailure{Code: code}, arrived, now)
}

// settle runs the policy for the attempt that just ended (the task is
// already Rejected/Failed), closes the attempt's command row and does what
// the policy says. It reports whether a new command was enqueued (the
// caller kicks the dispatcher after commit).
//
// arrived says the container had already reached its station when the
// attempt ended (task 3 review M2): it is in place, so a new REQUEST would
// only move it again. Such an attempt is never re-minted: the saga stalls
// and escalates, and the task stays claimable (the ruling).
func (s *transportSaga) settle(ctx context.Context, t *task.Task, failure TransportFailure, arrived bool, now time.Time) (bool, error) {
	cur := t.Transport()
	row, err := s.commands.FindByID(ctx, t.RequestIDFor(cur.Attempt))
	if err != nil {
		return false, err
	}
	if row != nil {
		if err := s.commands.MarkDone(ctx, row.ID, now); err != nil {
			return false, err
		}
	}
	// failure is never Transient here: a spent same-key window reaches
	// settle as the ATTEMPT_DEADLINE code, after the dispatcher read the
	// deadline from the persisted row (DispatchTransport.transient).
	action := NextTransportAction(TransportPolicyInput{Failure: failure, Attempt: cur.LegAttempt(), Now: now, Cfg: s.cfg.Retry})
	if action.Kind == EnqueueNewAttempt && row == nil {
		action = TransportAction{Kind: Stall, Reason: action.Reason, Detail: "the attempt's command row is missing, cannot re-mint its request"}
		s.logger.ErrorContext(ctx, "transport command row missing, stalling", "task_id", logSafe(string(t.Id())), "request_id", logSafe(t.RequestIDFor(cur.Attempt)))
	}
	if action.Kind == EnqueueNewAttempt && arrived {
		action = TransportAction{Kind: Stall, Reason: action.Reason, Detail: "the container had already arrived, not re-requested"}
	}
	switch action.Kind {
	case EnqueueNewAttempt:
		return s.newAttempt(ctx, t, *row, action, now)
	case Settle:
		return false, s.tasks.Save(ctx, t)
	default:
		return false, s.stall(ctx, t, action, now)
	}
}

// newAttempt mints the next attempt: a NEW id and a NEW key (P4-R21), the
// route copied from the attempt that ended. A domain refusal at the ceiling
// (ErrAttemptExhausted) stalls instead.
func (s *transportSaga) newAttempt(ctx context.Context, t *task.Task, prev ports.TransportCommand, action TransportAction, now time.Time) (bool, error) {
	container := t.Transport().ContainerID
	if err := t.NextAttempt(now, s.cfg.Retry.MaxAttempts); err != nil {
		if errors.Is(err, task.ErrAttemptExhausted) {
			return false, s.stall(ctx, t, TransportAction{Kind: Stall, Reason: action.Reason, Detail: err.Error()}, now)
		}
		return false, err
	}
	if err := t.MarkTransportRequested(container, now); err != nil {
		return false, err
	}
	due := now.Add(action.After)
	id := t.RequestIDFor(t.Transport().Attempt)
	next := prev
	next.ID, next.IdempotencyKey, next.Attempts = id, id, 0
	next.Payload.RequestID, next.Payload.IdempotencyKey = id, id
	next.NextAttemptAt, next.CreatedAt = due, due
	if err := s.tasks.Save(ctx, t); err != nil {
		return false, err
	}
	return true, s.commands.Enqueue(ctx, next)
}

// stall records the end of the saga: the task keeps its AwaitingContainer
// status (it never becomes claimable without its container), the refusal
// stays on the transport, and TaskTransportExhausted is published (D8).
func (s *transportSaga) stall(ctx context.Context, t *task.Task, action TransportAction, now time.Time) error {
	level := slog.LevelWarn
	if action.Unknown {
		level = slog.LevelError
	}
	s.logger.Log(ctx, level, "transport saga stalled", "task_id", logSafe(string(t.Id())), "reason", logSafe(action.Reason), "detail", logSafe(action.Detail))
	if err := s.tasks.Save(ctx, t); err != nil {
		return err
	}
	cur := t.Transport()
	return s.publisher.Publish(ctx, shared.NewTaskTransportExhausted(t.Id(), t.OrderRef(), cur.ContainerID, cur.Attempt,
		t.RequestIDFor(cur.Attempt), action.Reason, action.Detail, now))
}

func transportLogger(l *slog.Logger) *slog.Logger {
	if l != nil {
		return l
	}
	return slog.Default()
}
