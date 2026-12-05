package task

import "time"

// BeginReturnLeg starts the RETURN leg of a goods-to-person pick (plan
// 05b, D4c): the container, now at the station, goes back to automated
// storage as one more transport of the same task. It is valid only once
// the container reached the station (ArrivedAtStation, or Completed after
// the arrival) and moves the aggregate to None with Attempt+1, keeping the
// container, so the leg derives a NEW request id (<taskId>-attempt-<n+1>,
// P4-R21) and the caller continues with MarkTransportRequested. A
// transport still in flight is ErrTransportActive; one that never arrived
// (None, Failed, Rejected) is ErrNoActiveTransport.
func (t *Task) BeginReturnLeg(at time.Time) error {
	switch t.transport.State {
	case TransportArrivedAtStation, TransportCompleted:
		t.transport.LegBase = t.transport.Attempt
		t.transport.Attempt++
		t.transport.OrderID = ""
		t.transport.Refusal = ""
		t.transport.State = TransportNone
		return nil
	case TransportRequested, TransportAccepted:
		return ErrTransportActive
	default:
		return ErrNoActiveTransport
	}
}
