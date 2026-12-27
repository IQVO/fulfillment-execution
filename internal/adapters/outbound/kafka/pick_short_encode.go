package kafka

import (
	"context"
	"fmt"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// PickShortReportedData is the payload of a published PickShortReported event
// (ADR 0080). It carries no station and no worker. order_ref, line_no and
// site_id are resolved from the task as for TaskCompleted, and omitted when
// unknown, as is requested_quantity for a task without a pick plan.
type PickShortReportedData struct {
	TaskId            string `json:"task_id"`
	SKU               string `json:"sku"`
	Bin               string `json:"bin"`
	Reason            string `json:"reason"`
	PickedQuantity    int    `json:"picked_quantity"`
	RequestedQuantity int    `json:"requested_quantity,omitempty"`
	OrderRef          string `json:"order_ref,omitempty"`
	LineNo            int    `json:"line_no,omitempty"`
	SiteId            string `json:"site_id,omitempty"`
	// WorkUnitId is the released work unit of the task, so
	// wes-work-planning can free its WIP slot; omitted when unknown.
	WorkUnitId string `json:"work_unit_id,omitempty"`
}

// encodeTaskOutcome encodes the two facts that close a task (one switch arm of
// Encode, which sits at the cyclomatic limit).
func (p *Publisher) encodeTaskOutcome(ctx context.Context, e shared.DomainEvent) ([]Encoded, error) {
	switch ev := e.(type) {
	case shared.TaskCompleted:
		return p.encodeTaskCompleted(ctx, ev)
	case shared.PickShortReported:
		return p.encodePickShortReported(ctx, ev)
	}
	return nil, nil
}

func (p *Publisher) encodePickShortReported(ctx context.Context, ev shared.PickShortReported) ([]Encoded, error) {
	t, err := p.Tasks.FindById(ctx, ev.TaskId)
	if err != nil {
		return nil, fmt.Errorf("kafka: lookup task %s for enrichment: %w", ev.TaskId, err)
	}
	data := PickShortReportedData{
		TaskId: string(ev.TaskId), SKU: ev.SKU, Bin: ev.Bin, Reason: ev.Reason,
		PickedQuantity: ev.PickedQuantity, RequestedQuantity: ev.RequestedQuantity,
	}
	if t != nil {
		data.WorkUnitId = string(t.OrderRef())
		data.OrderRef, data.LineNo, data.SiteId = t.SourceOrderId(), t.SourceLineNo(), completedTaskSite(t)
	}
	enc, err := p.encodeIntegration(entityTask, "PickShortReported", string(ev.TaskId), ev.OccurredAt(), data)
	if err != nil {
		return nil, err
	}
	return []Encoded{enc}, nil
}
