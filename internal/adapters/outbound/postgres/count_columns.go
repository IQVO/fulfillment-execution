package postgres

import "github.com/claudioed/fulfillment-execution/internal/domain/task"

// countColumns is a COUNT task's nullable block as stored (migration 0036,
// ADR 0081). Every field is nil for any other task.
type countColumns struct {
	taskId, bin, sku, reason *string
	counted                  *int
}

func countColumnsOf(t *task.Task) countColumns {
	var c countColumns
	if w := t.Count(); w != nil {
		c.taskId, c.bin, c.sku, c.reason = &w.CountTaskId, &w.Bin, nullableString(w.SKU), &w.Reason
	}
	c.counted = t.CountedQuantity()
	return c
}

func (c countColumns) values() []any { return []any{c.taskId, c.bin, c.sku, c.reason, c.counted} }

func (c *countColumns) dest() []any {
	return []any{&c.taskId, &c.bin, &c.sku, &c.reason, &c.counted}
}

// rehydrate returns nil work for a row that is not a COUNT task.
func (c countColumns) rehydrate() (*task.CountWork, *int) {
	if c.taskId == nil {
		return nil, nil
	}
	return &task.CountWork{CountTaskId: *c.taskId, Bin: derefString(c.bin), SKU: derefString(c.sku), Reason: derefString(c.reason)}, c.counted
}
