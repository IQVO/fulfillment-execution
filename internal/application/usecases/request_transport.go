package usecases

import (
	"errors"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// RequestTransport engages the transport edge for a task (plan 05b, D4, D5):
// it mutates the aggregate (MarkTransportRequested, EnterAwaitingContainer)
// and builds the one command the caller then saves and enqueues in the SAME
// unit of work — never a REST call (D10). It is a collaborator of the
// task-mutating use cases (CreateTask for the REQUEST of a replenishment or
// a goods-to-person pick, CompleteTask for the RETURN), not a use case with
// its own entry point: the unit of work belongs to its caller.
//
// With the mode off (the zero value) every method is a no-op returning no
// command: tasks behave byte-for-byte as before plan 05b (D2).
type RequestTransport struct {
	Commands ports.TransportCommands
	Config   TransportConfig
	// Kicker wakes the dispatcher after the caller's unit of work commits.
	// Optional.
	Kicker ports.TransportKicker
}

// Prepare starts the first transport of a just-built, not yet saved task:
// only with the mode http, a container id and a route (D4a/D4b). The
// returned command carries <taskId>-attempt-1 and its key; a REPLENISH or
// PICK task is left AwaitingContainer. nil, nil means "not engaged".
func (uc *RequestTransport) Prepare(t *task.Task, in TransportInput, now time.Time) (*ports.TransportCommand, error) {
	if !uc.Config.Enabled() || in.ContainerID == "" {
		return nil, nil
	}
	route, ok := DeriveTransportRoute(t, in.Station, now)
	if !ok {
		return nil, nil
	}
	if err := t.MarkTransportRequested(in.ContainerID, now); err != nil {
		return nil, err
	}
	if err := t.EnterAwaitingContainer(); err != nil {
		return nil, err
	}
	return newTransportCommand(t, route, in.ContainerID, now), nil
}

// PrepareReturn starts the RETURN leg of a just-completed goods-to-person
// pick (D4c): a NEW attempt (so a new request id and key) from the station
// back to the AS/RS. nil, nil when the edge is off, the task is not such a
// pick, or its container never arrived (nothing to return).
func (uc *RequestTransport) PrepareReturn(t *task.Task, station shared.StationId, now time.Time) (*ports.TransportCommand, error) {
	if !uc.Config.Enabled() || t.Transport().ContainerID == "" {
		return nil, nil
	}
	route, ok := DeriveReturnRoute(t, string(station), now)
	if !ok {
		return nil, nil
	}
	if err := t.BeginReturnLeg(now); err != nil {
		if errors.Is(err, task.ErrNoActiveTransport) || errors.Is(err, task.ErrTransportActive) {
			return nil, nil
		}
		return nil, err
	}
	container := t.Transport().ContainerID
	if err := t.MarkTransportRequested(container, now); err != nil {
		return nil, err
	}
	return newTransportCommand(t, route, container, now), nil
}

// Kick wakes the dispatcher; call it only after the unit of work that
// enqueued the command has committed.
func (uc *RequestTransport) Kick() {
	if uc != nil && uc.Kicker != nil {
		uc.Kicker.Kick()
	}
}

// newTransportCommand builds the REQUEST command of the task's CURRENT
// attempt (RequestIDFor is always called with the current attempt). The
// idempotency key is the request id: one key per attempt (P4-R21). due is
// both when the dispatcher may first send it and the start of the attempt's
// same-key retry window (persisted as the row's created_at).
func newTransportCommand(t *task.Task, route TransportRoute, container string, due time.Time) *ports.TransportCommand {
	id := t.RequestIDFor(t.Transport().Attempt)
	return &ports.TransportCommand{
		ID:     id,
		TaskID: string(t.Id()),
		Kind:   ports.TransportCommandRequest,
		Payload: ports.TransportRequest{
			RequestID: id, ContainerID: container, Source: route.Source, Destination: route.Destination,
			Purpose: route.Purpose, Priority: route.Priority, DueBy: route.DueBy, IdempotencyKey: id,
		},
		IdempotencyKey: id,
		NextAttemptAt:  due,
		CreatedAt:      due,
	}
}
