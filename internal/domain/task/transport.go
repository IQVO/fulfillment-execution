package task

import (
	"fmt"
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
}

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
