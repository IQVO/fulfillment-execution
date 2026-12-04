package shared

import "time"

// TaskTransportExhausted is raised when a task's transport saga stalls
// (plan 05b, D8): the attempts are spent, or MFC refused in a way no retry
// can fix. It is the escalation fact on warehouse.fulfillment.events;
// exception-management does not consume it yet (plan W0.5c will, and open the
// case), so today it reaches analytics only. No REST call goes to it. Reason is the canonical upper-case code of the last failure
// (CONTAINER_BUSY, DESTINATION_UNREACHABLE, ATTEMPT_DEADLINE, ...), Detail
// a short human sentence, Attempts the attempt counter at the stall and
// LastTransportRequestId the id of that last attempt.
type TaskTransportExhausted struct {
	base
	TaskId                 TaskId
	OrderRef               OrderRef
	ContainerId            string
	Attempts               int
	LastTransportRequestId string
	Reason                 string
	Detail                 string
}

// NewTaskTransportExhausted builds the fact; at is when the saga stalled
// (published as exhausted_at).
func NewTaskTransportExhausted(id TaskId, orderRef OrderRef, containerId string, attempts int, lastRequestId, reason, detail string, at time.Time) TaskTransportExhausted {
	return TaskTransportExhausted{
		base: base{Name: "TaskTransportExhausted", At: at}, TaskId: id, OrderRef: orderRef, ContainerId: containerId,
		Attempts: attempts, LastTransportRequestId: lastRequestId, Reason: reason, Detail: detail,
	}
}
