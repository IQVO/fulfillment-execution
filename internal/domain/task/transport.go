package task

import (
	"errors"
	"fmt"
	"time"
)

// TransportState is the lifecycle state of the task's transport correlation
// with material-flow-control (plan 05b, D5): one active transport per task.
type TransportState string

const (
	// TransportNone: no transport was ever requested (Attempt 0), or the
	// last attempt was spent and the aggregate is ready for the next one.
	TransportNone TransportState = "None"
	// TransportRequested: a transport request was sent and no answer or
	// fact has landed yet.
	TransportRequested TransportState = "Requested"
	// TransportAccepted: MFC accepted the request and returned a
	// transport order id.
	TransportAccepted TransportState = "Accepted"
	// TransportArrivedAtStation: the ContainerArrivedAtStation fact
	// landed for the current request.
	TransportArrivedAtStation TransportState = "ArrivedAtStation"
	// TransportCompleted is terminal: the transport order completed.
	TransportCompleted TransportState = "Completed"
	// TransportFailed is terminal for the attempt: the transport failed
	// with the recorded reason; only NextAttempt continues from here.
	TransportFailed TransportState = "Failed"
	// TransportRejected is terminal for the attempt: MFC refused the
	// request (synchronously or via TransportRejected); a rejected id is
	// never reused (P4-R21) and only NextAttempt continues from here.
	TransportRejected TransportState = "Rejected"
)

// Terminal reports whether the state ends the current attempt's saga
// (Completed, Failed or Rejected). A terminal transport refuses every
// further transport mutation except NextAttempt from Failed/Rejected.
func (s TransportState) Terminal() bool {
	return s == TransportCompleted || s == TransportFailed || s == TransportRejected
}

// Active reports whether a transport is in flight (Requested, Accepted or
// ArrivedAtStation) — the states a ContainerArrivedAtStation or an answer
// may still legitimately land on.
func (s TransportState) Active() bool {
	return s == TransportRequested || s == TransportAccepted || s == TransportArrivedAtStation
}

// Transport is the task's transport correlation value (plan 05b, D5): the
// container the transport moves (the tote LPN), the attempt counter (0 =
// never requested), the transport order id (empty until accepted), the
// state, and the refusal (the MFC reason or problem code, empty unless
// Failed/Rejected). The transport_request_id of the CURRENT attempt is
// derived — Task.RequestIDFor — from the task id and the attempt counter;
// a rejected id is never re-minted (P4-R21/P4-R22).
type Transport struct {
	ContainerID string
	Attempt     int
	OrderID     string
	State       TransportState
	Refusal     string
	// LegBase is the attempt counter at the start of the current leg (the
	// pick leg starts at 0, the RETURN leg at the pick's last attempt). The
	// counter itself only grows, so request ids are never reused; the retry
	// budget (MaxAttempts) counts attempts inside one leg: LegAttempt.
	LegBase int
}

// LegAttempt is the 1-based attempt number inside the current leg.
func (tr Transport) LegAttempt() int { return tr.Attempt - tr.LegBase }

// Transport returns the task's transport correlation value. A task created
// without transport carries the zero value: TransportNone, Attempt 0, empty
// container id — the exact shape every pre-transport row rehydrates to.
func (t *Task) Transport() Transport { return t.transport }

// RequestIDFor derives the transport_request_id of the given attempt
// (P4-R21: task id + attempt counter): task abc, attempt 2 ->
// "abc-attempt-2". Pure: the same task and attempt always derive the same
// id, and no method ever re-mints an id of an earlier attempt.
func (t *Task) RequestIDFor(attempt int) string {
	return fmt.Sprintf("%s-attempt-%d", t.id, attempt)
}

var (
	// ErrNoActiveTransport is returned by a transport transition that
	// needs an in-flight transport (or an accepted order, for completion)
	// when the task has none — logged-skip territory for the use case
	// applying a fact that does not match the current state.
	ErrNoActiveTransport = errors.New("task: no active transport")
	// ErrTransportTerminal is returned by every transport mutation from a
	// terminal state (Completed/Failed/Rejected) — except NextAttempt
	// from Failed/Rejected, the one way a new attempt begins.
	ErrTransportTerminal = errors.New("task: transport is terminal")
	// ErrAttemptExhausted is returned by NextAttempt when the task's
	// attempt counter has reached the caller's maximum: the task stalls.
	ErrAttemptExhausted = errors.New("task: transport attempts exhausted")
	// ErrTransportActive is returned when a new request or attempt is
	// started while a transport is still in flight — one active transport
	// per task.
	ErrTransportActive = errors.New("task: transport already active")
)

// MarkTransportRequested records that a transport request for containerID
// was sent. Valid only from None: the first request moves the attempt
// counter to 1; after NextAttempt the counter already names the new
// attempt. The at timestamp is the caller's event-stamping instant; the
// value type records no timestamps (the persistence schema stores none).
func (t *Task) MarkTransportRequested(containerID string, at time.Time) error {
	if t.transport.State.Terminal() {
		return ErrTransportTerminal
	}
	if t.transport.State.Active() {
		return ErrTransportActive
	}
	if t.transport.Attempt == 0 {
		t.transport.Attempt = 1
	}
	t.transport.ContainerID = containerID
	t.transport.OrderID = ""
	t.transport.Refusal = ""
	t.transport.State = TransportRequested
	return nil
}

// MarkTransportAccepted records MFC's acceptance: the order id is stamped
// and a Requested transport moves to Accepted. An ArrivedAtStation
// transport stays there — the arrival fact can beat the answer application
// (MFC matches by reference), and the late answer still stamps the order id.
func (t *Task) MarkTransportAccepted(orderID string, at time.Time) error {
	if t.transport.State.Terminal() {
		return ErrTransportTerminal
	}
	switch t.transport.State {
	case TransportRequested:
		t.transport.State = TransportAccepted
	case TransportArrivedAtStation:
	default:
		return ErrNoActiveTransport
	}
	t.transport.OrderID = orderID
	return nil
}

// MarkContainerArrived applies the ContainerArrivedAtStation fact: valid
// from Requested too (the fact can beat the answer application). A task
// waiting in AwaitingContainer becomes Pending — claimable — again.
func (t *Task) MarkContainerArrived(at time.Time) error {
	if t.transport.State.Terminal() {
		return ErrTransportTerminal
	}
	if !t.transport.State.Active() {
		return ErrNoActiveTransport
	}
	t.transport.State = TransportArrivedAtStation
	if t.status == AwaitingContainer {
		t.status = Pending
	}
	return nil
}

// MarkTransportCompleted applies the TransportCompleted fact. Only an
// accepted transport order can complete. MFC raises
// ContainerArrivedAtStation only for a STATION destination; a REPLENISH to
// a handoff ends with TransportCompleted alone, so completion also releases
// a task still waiting in AwaitingContainer (the container is there).
func (t *Task) MarkTransportCompleted(at time.Time) error {
	if t.transport.State.Terminal() {
		return ErrTransportTerminal
	}
	if t.transport.State != TransportAccepted && t.transport.State != TransportArrivedAtStation {
		return ErrNoActiveTransport
	}
	t.transport.State = TransportCompleted
	if t.status == AwaitingContainer {
		t.status = Pending
	}
	return nil
}

// MarkTransportFailed ends the current attempt as Failed with the MFC
// reason recorded as the refusal. Valid from any active state.
func (t *Task) MarkTransportFailed(reason string, at time.Time) error {
	if t.transport.State.Terminal() {
		return ErrTransportTerminal
	}
	if !t.transport.State.Active() {
		return ErrNoActiveTransport
	}
	t.transport.State = TransportFailed
	t.transport.Refusal = reason
	return nil
}

// MarkTransportRejected ends the current attempt as Rejected with the
// refusal recorded — the asynchronous twin of the 422 answer (D7). Only a
// requested, not yet accepted transport can be rejected.
func (t *Task) MarkTransportRejected(reason string, at time.Time) error {
	if t.transport.State.Terminal() {
		return ErrTransportTerminal
	}
	if t.transport.State != TransportRequested {
		return ErrNoActiveTransport
	}
	t.transport.State = TransportRejected
	t.transport.Refusal = reason
	return nil
}

// NextAttempt is the ONLY way out of Failed/Rejected: it moves the
// aggregate back to None with Attempt+1 and clears OrderID/Refusal, keeping
// the container. The old request id never reappears — the next request
// derives <taskId>-attempt-<n+1> (P4-R21/P4-R22). maxAttempts is the
// caller's retry policy (TRANSPORT_MAX_ATTEMPTS); at the ceiling the task
// stalls with ErrAttemptExhausted.
func (t *Task) NextAttempt(at time.Time, maxAttempts int) error {
	switch t.transport.State {
	case TransportFailed, TransportRejected:
		if t.transport.LegAttempt() >= maxAttempts {
			return ErrAttemptExhausted
		}
		t.transport.Attempt++
		t.transport.OrderID = ""
		t.transport.Refusal = ""
		t.transport.State = TransportNone
		return nil
	case TransportCompleted:
		return ErrTransportTerminal
	case TransportRequested, TransportAccepted, TransportArrivedAtStation:
		return ErrTransportActive
	default:
		return ErrNoActiveTransport
	}
}
