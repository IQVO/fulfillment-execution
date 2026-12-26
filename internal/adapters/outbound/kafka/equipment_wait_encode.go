package kafka

import (
	"encoding/json"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// TaskWaitingForEquipmentData is the payload of a published
// TaskWaitingForEquipment event (ADR 0077): a Pending task needs equipment
// that no usable active session at its site can provide. No context consumes
// it yet. Every field comes straight off the domain event, so the encoder
// reads nothing. cpt is omitted when the task has none.
type TaskWaitingForEquipmentData struct {
	TaskId              string     `json:"task_id"`
	TaskType            string     `json:"task_type"`
	SiteId              string     `json:"site_id"`
	MissingCapabilities []string   `json:"missing_capabilities"`
	CPT                 *time.Time `json:"cpt,omitempty"`
	ReportedAt          time.Time  `json:"reported_at"`
}

func waitingForEquipmentData(ev shared.TaskWaitingForEquipment) TaskWaitingForEquipmentData {
	d := TaskWaitingForEquipmentData{
		TaskId: string(ev.TaskId), TaskType: ev.TaskType, SiteId: ev.SiteId,
		MissingCapabilities: append([]string{}, ev.Missing...), ReportedAt: ev.OccurredAt().UTC(),
	}
	if ev.CPT != nil {
		cpt := ev.CPT.UTC()
		d.CPT = &cpt
	}
	return d
}

// encodeTaskWaitingForEquipment builds the integration-stream wire form; the
// key is the task id, so per-task ordering holds.
func (p *Publisher) encodeTaskWaitingForEquipment(ev shared.TaskWaitingForEquipment) ([]Encoded, error) {
	enc, err := p.encodeIntegration(entityTask, "TaskWaitingForEquipment", string(ev.TaskId), ev.OccurredAt(), waitingForEquipmentData(ev))
	if err != nil {
		return nil, err
	}
	return []Encoded{enc}, nil
}

// waitingForEquipmentPayload is the analytics twin of the integration data:
// the same fields, the same bytes.
func waitingForEquipmentPayload(ev shared.TaskWaitingForEquipment) json.RawMessage {
	return mustMarshal(waitingForEquipmentData(ev))
}
