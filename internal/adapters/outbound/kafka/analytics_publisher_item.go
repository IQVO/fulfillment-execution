package kafka

import (
	"context"
	"encoding/json"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// Per-scan ItemPicked analytics occurrence (ADR 0069): split out of
// analytics_publisher.go to keep that file inside the 300-code-line
// file-length budget.

// marshalItemPicked maps an ItemPicked. The v1 required fields (task_id,
// task_type) are always present; the scan detail and the order/line
// correlation are OPTIONAL and omitted when empty (ADR 0040/0041 additive
// precedent), so the thin NewItemPicked form stays byte-identical.
func (p *AnalyticsPublisher) marshalItemPicked(ctx context.Context, ev shared.ItemPicked) (entity, eventName, key string, data json.RawMessage, ok bool) {
	d := map[string]any{
		attrTaskID:   string(ev.TaskId),
		attrTaskType: p.taskType(ctx, ev.TaskId),
	}
	if s := ev.Scan; s != nil {
		setIfNotEmpty(d, "sku", s.SKU)
		setIfNotEmpty(d, "gtin", s.GTIN)
		setIfNotEmpty(d, "level", s.Level)
		setIfPositive(d, "added_eaches", s.AddedEaches)
		setIfPositive(d, "picked_eaches", s.PickedEaches)
		setIfPositive(d, "planned_eaches", s.PlannedEaches)
		setIfNotEmpty(d, "order_ref", p.orderRef(ctx, ev.TaskId))
		setIfPositive(d, "line_no", p.lineNo(ctx, ev.TaskId))
	}
	return entityTask, "ItemPicked", string(ev.TaskId), mustMarshal(d), true
}

func setIfNotEmpty(d map[string]any, k, v string) {
	if v != "" {
		d[k] = v
	}
}

func setIfPositive(d map[string]any, k string, v int) {
	if v > 0 {
		d[k] = v
	}
}
