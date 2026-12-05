package ports

import (
	"context"
	"errors"
	"time"
)

// TransportCommandKind is what a queued transport command asks of MFC.
type TransportCommandKind string

const (
	// TransportCommandRequest posts POST /transport-requests.
	TransportCommandRequest TransportCommandKind = "REQUEST"
	// TransportCommandCancel posts the cancellation of a request id.
	TransportCommandCancel TransportCommandKind = "CANCEL"
)

// TransportCommand is one row of the transport command outbox (plan 05b,
// D10/D11): written inside the task-mutating unit of work, drained by the
// dispatcher OUTSIDE any transaction.
//
// CreatedAt is the clock start of the attempt's same-key retry window
// (TRANSPORT_ATTEMPT_DEADLINE). It is PERSISTED with the row — a restart
// never resets it. For a re-minted attempt it is the instant the first
// dispatch is due (enqueue time + the inter-attempt backoff), so a long
// backoff never eats the deadline of the attempt it precedes.
type TransportCommand struct {
	ID             string
	TaskID         string
	Kind           TransportCommandKind
	Payload        TransportRequest
	IdempotencyKey string
	// Attempts counts the dispatch tries made so far on this row (the
	// same-key retry step).
	Attempts      int
	NextAttemptAt time.Time
	CreatedAt     time.Time
}

// ErrTransportRequestExists is returned by Enqueue when a REQUEST row with a
// different command id already carries the same transport_request_id: a
// request id is unique forever (P4-R21), enforced by the store.
var ErrTransportRequestExists = errors.New("transport command: request id already enqueued")

// TransportCommands is the command-outbox port.
//
// Enqueue runs inside the use case's unit of work (it is bound to the ctx
// scope exactly like a repo Save). Due, FindByID, Reschedule, MarkDone and
// MarkFailed are the dispatcher's. Enqueue of an id already present is a
// no-op (a command id is deterministic: the request id, or
// "cancel-<request id>").
//
// After-commit kick: use cases call TransportKicker.Kick() once the unit
// of work has committed, so the dispatcher drains without waiting for its
// 200 ms poll.
type TransportCommands interface {
	Enqueue(ctx context.Context, cmd TransportCommand) error
	// Due returns up to limit PENDING commands with NextAttemptAt <= now,
	// oldest first.
	Due(ctx context.Context, now time.Time, limit int) ([]TransportCommand, error)
	// FindByID returns the row (any status) or nil when absent. It is how
	// the apply paths read the persisted retry row (CreatedAt).
	FindByID(ctx context.Context, id string) (*TransportCommand, error)
	// Reschedule keeps the row PENDING for a later try of the SAME id and
	// key, recording the new try count.
	Reschedule(ctx context.Context, id string, nextAttemptAt time.Time, attempts int) error
	// Retract closes (as failed) a PENDING row that was never sent: its
	// NextAttemptAt is still after now, so no dispatcher can be sending it.
	// It reports whether it retracted; any other row is left as it is.
	Retract(ctx context.Context, id string, now time.Time) (bool, error)
	MarkDone(ctx context.Context, id string, at time.Time) error
	MarkFailed(ctx context.Context, id string, at time.Time) error
}

// TransportKicker wakes the dispatcher after a commit that enqueued a
// command. Optional: a nil kicker leaves the 200 ms poll to do it.
type TransportKicker interface {
	Kick()
}
