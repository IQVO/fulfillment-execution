package usecases

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// TransportFactKind names the five MFC facts this service consumes (D6).
type TransportFactKind string

const (
	TransportFactAccepted  TransportFactKind = "TransportAccepted"
	TransportFactRejected  TransportFactKind = "TransportRejected"
	TransportFactCompleted TransportFactKind = "TransportCompleted"
	TransportFactFailed    TransportFactKind = "TransportFailed"
	TransportFactArrived   TransportFactKind = "ContainerArrivedAtStation"
)

// TransportFact is one decoded MFC fact, already validated at the wire
// boundary (Task 5): the CloudEvents id (the idempotency key), the kind
// (from the full CloudEvents type), the transport_request_id it answers
// and the kind's own fields (OrderID for accepted, Reason for rejected and
// failed).
type TransportFact struct {
	EventID   string
	Kind      TransportFactKind
	RequestID string
	OrderID   string
	Reason    string
	Detail    string
	At        time.Time
}

// ApplyTransportFact applies one MFC fact exactly once despite Kafka's
// at-least-once delivery: the processed-event claim and the task mutation
// (and any command or exhaustion event it causes) run inside ONE unit of
// work, like ApplyWorkReleased.
//
// A fact is matched on the task's CURRENT request id. A fact for an id this
// service never issued, for a past or future attempt, or that does not fit
// the transport's state is a logged skip returning nil — never an error,
// never a DLQ (fleet consumer checklist); the claim stays committed so the
// redelivery is skipped too.
type ApplyTransportFact struct {
	Tasks      ports.TaskRepo
	Processed  ports.ProcessedEvents
	Commands   ports.TransportCommands
	Publisher  ports.EventPublisher
	Clock      ports.Clock
	Config     TransportConfig
	Kicker     ports.TransportKicker
	UnitOfWork ports.UnitOfWork
	Logger     *slog.Logger
}

// Execute applies f. A nil return means the fact is fully handled (applied,
// skipped, or already applied by an earlier delivery); a non-nil error is
// transient and the caller retries the same message.
func (uc *ApplyTransportFact) Execute(ctx context.Context, f TransportFact) error {
	marked, enqueued := false, false
	err := atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		isNew, err := uc.Processed.MarkProcessed(ctx, f.EventID)
		if err != nil {
			return fmt.Errorf("mark processed %s: %w", f.EventID, err)
		}
		if !isNew {
			return nil
		}
		marked = true
		enqueued, err = uc.apply(ctx, f)
		return err
	})
	if err != nil {
		return uc.undoClaim(ctx, f, err, marked)
	}
	if enqueued && uc.Kicker != nil {
		uc.Kicker.Kick()
	}
	return nil
}

// undoClaim releases the in-memory processed-event claim of a failed apply
// when there is no unit of work to roll it back (ProcessedEventReleaser), so
// the redelivery re-applies; it returns err (joined with a release failure).
func (uc *ApplyTransportFact) undoClaim(ctx context.Context, f TransportFact, err error, marked bool) error {
	if uc.UnitOfWork != nil || !marked {
		return err
	}
	if releaser, ok := uc.Processed.(ports.ProcessedEventReleaser); ok {
		if relErr := releaser.ReleaseProcessed(ctx, f.EventID); relErr != nil {
			return errors.Join(err, fmt.Errorf("release processed-event mark %s: %w", f.EventID, relErr))
		}
	}
	return err
}

func (uc *ApplyTransportFact) saga() *transportSaga {
	return &transportSaga{tasks: uc.Tasks, commands: uc.Commands, publisher: uc.Publisher, cfg: uc.Config, logger: transportLogger(uc.Logger)}
}

func (uc *ApplyTransportFact) skip(ctx context.Context, f TransportFact, reason string) (bool, error) {
	transportLogger(uc.Logger).InfoContext(ctx, "transport fact skipped",
		"reason", reason, "kind", string(f.Kind), "event_id", logSafe(f.EventID), "transport_request_id", logSafe(f.RequestID))
	return false, nil
}

// resolve finds the task whose CURRENT attempt the fact answers; reason is
// the skip reason when it does not.
func (uc *ApplyTransportFact) resolve(ctx context.Context, f TransportFact) (t *task.Task, reason string, err error) {
	taskID, attempt, ok := parseTransportRequestID(f.RequestID)
	if !ok {
		return nil, "unparseable_request_id", nil
	}
	t, err = uc.Tasks.FindById(ctx, shared.TaskId(taskID))
	if err != nil {
		return nil, "", err
	}
	if t == nil {
		return nil, "unknown_task", nil
	}
	switch cur := t.Transport().Attempt; {
	case cur == 0:
		return nil, "no_transport", nil
	case attempt < cur:
		return nil, "past_attempt", nil
	case attempt > cur:
		return nil, "future_attempt", nil
	}
	return t, "", nil
}

func (uc *ApplyTransportFact) apply(ctx context.Context, f TransportFact) (bool, error) {
	t, reason, err := uc.resolve(ctx, f)
	if err != nil {
		return false, err
	}
	if t == nil {
		return uc.skip(ctx, f, reason)
	}
	now := uc.Clock.Now()
	enqueued, err := uc.mutate(ctx, t, f, now)
	if isTransportStateConflict(err) {
		return uc.skip(ctx, f, "state_conflict")
	}
	return enqueued, err
}

func (uc *ApplyTransportFact) mutate(ctx context.Context, t *task.Task, f TransportFact, now time.Time) (bool, error) {
	switch f.Kind {
	case TransportFactRejected:
		return uc.saga().rejectAttempt(ctx, t, f.Reason, now)
	case TransportFactFailed:
		return uc.saga().failAttempt(ctx, t, f.Reason, now)
	case TransportFactArrived:
		return false, uc.release(ctx, t, now, t.MarkContainerArrived)
	case TransportFactCompleted:
		return false, uc.release(ctx, t, now, t.MarkTransportCompleted)
	}
	if err := markSimpleFact(t, f, now); err != nil {
		return false, err
	}
	return false, uc.Tasks.Save(ctx, t)
}

// markSimpleFact applies the fact that only moves the transport state.
func markSimpleFact(t *task.Task, f TransportFact, now time.Time) error {
	if f.Kind == TransportFactAccepted {
		return t.MarkTransportAccepted(f.OrderID, now)
	}
	return fmt.Errorf("usecases: unsupported transport fact %q", f.Kind)
}

// release applies ContainerArrivedAtStation (a station destination) or
// TransportCompleted (the only fact for a handoff destination): a task
// waiting in AwaitingContainer becomes Pending and enters the pool, so
// TaskAvailable is raised now (it was not at creation). A task that was
// already released (arrival, then completion) announces nothing twice.
func (uc *ApplyTransportFact) release(ctx context.Context, t *task.Task, now time.Time, mark func(time.Time) error) error {
	was := t.Status()
	if err := mark(now); err != nil {
		return err
	}
	if err := uc.Tasks.Save(ctx, t); err != nil {
		return err
	}
	if was == task.AwaitingContainer {
		return uc.Publisher.Publish(ctx, shared.NewTaskAvailable(t.Id(), now))
	}
	return nil
}
