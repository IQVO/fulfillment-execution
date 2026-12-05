package postgres

import (
	"fmt"

	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// transportColumns is a task's transport correlation as stored (migration
// 0029, plan 05b D11). container_id, transport_request_id, order id, state
// and refusal are NULL for a task that never engaged the transport path;
// attempt and leg base default to 0.
type transportColumns struct {
	containerID, requestID, orderID, state, refusal *string
	attempt, legBase                                int
}

// transportColumnsOf maps t's transport onto its columns. The request id is
// derived (task.RequestIDFor) and stored for operators and the read model; it
// is never read back as state.
func transportColumnsOf(t *task.Task) transportColumns {
	tr := t.Transport()
	c := transportColumns{
		containerID: nullableString(tr.ContainerID), orderID: nullableString(tr.OrderID),
		refusal: nullableString(tr.Refusal), attempt: tr.Attempt, legBase: tr.LegBase,
	}
	if tr.State != task.TransportNone && tr.State != "" {
		s := string(tr.State)
		c.state = &s
	}
	if tr.Attempt > 0 {
		c.requestID = nullableString(t.RequestIDFor(tr.Attempt))
	}
	return c
}

// values is the INSERT argument order of taskColumns' transport tail.
func (c transportColumns) values() []any {
	return []any{c.containerID, c.attempt, c.requestID, c.orderID, c.state, c.refusal, c.legBase}
}

// dest is the Scan destination order of taskColumns' transport tail.
func (c *transportColumns) dest() []any {
	return []any{&c.containerID, &c.attempt, &c.requestID, &c.orderID, &c.state, &c.refusal, &c.legBase}
}

var knownTransportStates = map[task.TransportState]bool{
	task.TransportNone: true, task.TransportRequested: true, task.TransportAccepted: true,
	task.TransportArrivedAtStation: true, task.TransportCompleted: true, task.TransportFailed: true,
	task.TransportRejected: true,
}

// rehydrate rebuilds the transport value. A NULL state is TransportNone,
// exactly like a row written before migration 0029; a stored state that no
// longer names a transport state fails the rehydrate (same discipline as the
// status/type validation).
func (c transportColumns) rehydrate(id string) (task.Transport, error) {
	state := task.TransportNone
	if c.state != nil {
		state = task.TransportState(*c.state)
		if !knownTransportStates[state] {
			return task.Transport{}, fmt.Errorf("rehydrate task %q: unknown transport state %q", id, *c.state)
		}
	}
	return task.Transport{
		ContainerID: derefString(c.containerID), Attempt: c.attempt, OrderID: derefString(c.orderID),
		State: state, Refusal: derefString(c.refusal), LegBase: c.legBase,
	}, nil
}
