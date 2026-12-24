package kafka

import (
	"encoding/json"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// TaskTransportExhaustedData is the payload of a published
// TaskTransportExhausted event (plan 05b, D8): a task whose transport saga
// stalled — attempts spent, or a refusal no retry can fix.
// exception-management does NOT consume it yet (it ignores the type until
// plan W0.5c lands a handler and policy); until then it reaches analytics
// only. Every field comes straight off the domain event.
type TaskTransportExhaustedData struct {
	TaskId                 string    `json:"task_id"`
	OrderRef               string    `json:"order_ref"`
	ContainerId            string    `json:"container_id"`
	Attempts               int       `json:"attempts"`
	LastTransportRequestId string    `json:"last_transport_request_id"`
	Reason                 string    `json:"reason"`
	Detail                 string    `json:"detail"`
	ExhaustedAt            time.Time `json:"exhausted_at"`
}

func transportExhaustedData(ev shared.TaskTransportExhausted) TaskTransportExhaustedData {
	return TaskTransportExhaustedData{
		TaskId: string(ev.TaskId), OrderRef: string(ev.OrderRef), ContainerId: ev.ContainerId, Attempts: ev.Attempts,
		LastTransportRequestId: ev.LastTransportRequestId, Reason: ev.Reason, Detail: ev.Detail, ExhaustedAt: ev.OccurredAt().UTC(),
	}
}

// encodeTaskTransportExhausted builds the integration-stream wire form; the
// key is the task id, so per-task ordering holds.
func (p *Publisher) encodeTaskTransportExhausted(ev shared.TaskTransportExhausted) ([]Encoded, error) {
	enc, err := p.encodeIntegration(entityTask, "TaskTransportExhausted", string(ev.TaskId), ev.OccurredAt(), transportExhaustedData(ev))
	if err != nil {
		return nil, err
	}
	return []Encoded{enc}, nil
}

// transportExhaustedPayload is the analytics twin of the integration data:
// the same fields, the same bytes.
func transportExhaustedPayload(ev shared.TaskTransportExhausted) json.RawMessage {
	return mustMarshal(transportExhaustedData(ev))
}
