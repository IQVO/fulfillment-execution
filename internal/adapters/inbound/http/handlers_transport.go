package http

import "github.com/claudioed/fulfillment-execution/internal/domain/task"

// transportResponse is the transport block of a task on the read model.
// Every field but attempt and state is omitted while empty.
type transportResponse struct {
	ContainerId string `json:"containerId,omitempty"`
	Attempt     int    `json:"attempt"`
	RequestId   string `json:"requestId,omitempty"`
	OrderId     string `json:"orderId,omitempty"`
	State       string `json:"state"`
	Refusal     string `json:"refusal,omitempty"`
}

// toTransportResponse maps the task's transport correlation, or nil for a
// task that never engaged the transport path (attempt 0, no container).
func toTransportResponse(t *task.Task) *transportResponse {
	tr := t.Transport()
	if tr.Attempt == 0 && tr.ContainerID == "" && (tr.State == task.TransportNone || tr.State == "") {
		return nil
	}
	resp := &transportResponse{ContainerId: tr.ContainerID, Attempt: tr.Attempt, OrderId: tr.OrderID, State: string(tr.State), Refusal: tr.Refusal}
	if tr.Attempt > 0 {
		resp.RequestId = t.RequestIDFor(tr.Attempt)
	}
	return resp
}
