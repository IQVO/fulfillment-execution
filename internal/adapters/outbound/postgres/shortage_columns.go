package postgres

import "github.com/claudioed/fulfillment-execution/internal/domain/task"

// shortageColumns is a SHORTED task's nullable report as stored (migration
// 0034, ADR 0080). Every field is nil for any other task.
type shortageColumns struct {
	reason, sku, bin *string
	picked           *int
}

func shortageColumnsOf(t *task.Task) shortageColumns {
	var c shortageColumns
	if s := t.Shortage(); s != nil {
		reason, picked := string(s.Reason), s.PickedQuantity
		c.reason, c.sku, c.bin, c.picked = &reason, &s.SKU, &s.BinId, &picked
	}
	return c
}

func (c shortageColumns) values() []any { return []any{c.reason, c.picked, c.bin, c.sku} }

func (c *shortageColumns) dest() []any { return []any{&c.reason, &c.picked, &c.bin, &c.sku} }

func (c shortageColumns) rehydrate() *task.PickShortage {
	if c.reason == nil || c.picked == nil {
		return nil
	}
	return &task.PickShortage{
		Reason: task.ShortageReason(*c.reason), PickedQuantity: *c.picked,
		BinId: derefString(c.bin), SKU: derefString(c.sku),
	}
}
