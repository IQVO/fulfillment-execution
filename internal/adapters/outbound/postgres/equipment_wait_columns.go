package postgres

import (
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// equipmentWaitColumns is a task's wait episode as stored (migration 0033, ADR
// 0077): when the stall sweep first saw it waiting for equipment nobody holds
// and when it reported it. Both are NULL for a task that is not waiting.
type equipmentWaitColumns struct {
	since, reported *time.Time
}

func equipmentWaitColumnsOf(t *task.Task) equipmentWaitColumns {
	return equipmentWaitColumns{since: t.EquipmentWaitSince(), reported: t.EquipmentWaitReportedAt()}
}

// values is the INSERT argument order of taskColumns' equipment wait tail.
func (c equipmentWaitColumns) values() []any { return []any{c.since, c.reported} }

// dest is the Scan destination order of taskColumns' equipment wait tail.
func (c *equipmentWaitColumns) dest() []any { return []any{&c.since, &c.reported} }
