package kafka

import (
	"encoding/json"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// TaskLeaseReleasedData is the payload of a published TaskLeaseReleased event
// (ADR 0076): a leased task went back to the pool because the equipment it
// needs went away from the station. No context consumes it yet. Every field
// comes straight off the domain event, so the encoder reads nothing.
type TaskLeaseReleasedData struct {
	TaskId     string    `json:"task_id"`
	TaskType   string    `json:"task_type"`
	StationId  string    `json:"station_id"`
	Reason     string    `json:"reason"`
	ReleasedAt time.Time `json:"released_at"`
}

func leaseReleasedData(ev shared.TaskLeaseReleased) TaskLeaseReleasedData {
	return TaskLeaseReleasedData{
		TaskId: string(ev.TaskId), TaskType: ev.TaskType, StationId: string(ev.StationId),
		Reason: ev.Reason, ReleasedAt: ev.OccurredAt().UTC(),
	}
}

// encodeTaskLeaseReleased builds the integration-stream wire form; the key is
// the task id, so per-task ordering holds.
func (p *Publisher) encodeTaskLeaseReleased(ev shared.TaskLeaseReleased) ([]Encoded, error) {
	enc, err := p.encodeIntegration(entityTask, "TaskLeaseReleased", string(ev.TaskId), ev.OccurredAt(), leaseReleasedData(ev))
	if err != nil {
		return nil, err
	}
	return []Encoded{enc}, nil
}

// leaseReleasedPayload is the analytics twin of the integration data: the same
// fields, the same bytes.
func leaseReleasedPayload(ev shared.TaskLeaseReleased) json.RawMessage {
	return mustMarshal(leaseReleasedData(ev))
}

// encodeStallFact encodes the task facts that announce a stall or an undone
// claim without reading the task: TaskTransportExhausted, TaskLeaseReleased
// and TaskWaitingForEquipment (one switch arm of Encode, which sits at the
// cyclomatic limit).
func (p *Publisher) encodeStallFact(e shared.DomainEvent) ([]Encoded, error) {
	switch ev := e.(type) {
	case shared.TaskTransportExhausted:
		return p.encodeTaskTransportExhausted(ev)
	case shared.TaskLeaseReleased:
		return p.encodeTaskLeaseReleased(ev)
	case shared.TaskWaitingForEquipment:
		return p.encodeTaskWaitingForEquipment(ev)
	}
	return nil, nil
}
