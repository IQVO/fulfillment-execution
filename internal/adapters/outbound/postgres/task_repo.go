// Package postgres provides pgxpool-backed implementations of every
// outbound port, plus golang-migrate wiring for schema migrations.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// TaskRepo is a pgxpool-backed implementation of ports.TaskRepo.
type TaskRepo struct {
	pool *pgxpool.Pool
}

// NewTaskRepo constructs a TaskRepo backed by pool.
func NewTaskRepo(pool *pgxpool.Pool) *TaskRepo {
	return &TaskRepo{pool: pool}
}

// taskInsertSQL upserts a task row: INSERT, and on an id conflict a full
// UPDATE of every column (an id carries its whole current state). The
// placeholders follow taskColumns' order, built by taskInsertArgs.
const taskInsertSQL = `
	INSERT INTO tasks (` + taskColumns + `)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19,
	        $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37,
	        $38, $39, $40, $41, $42, $43, $44, $45, $46, $47, $48, $49,
	        $50, $51, $52, $53, $54, $55, $56, $57, $58, $59, $60, $61, $62,
	        $63, $64, $65, $66, $67)
	ON CONFLICT (id) DO UPDATE SET
		task_type = EXCLUDED.task_type,
		status = EXCLUDED.status,
		cpt = EXCLUDED.cpt,
		order_ref = EXCLUDED.order_ref,
		required_capabilities = EXCLUDED.required_capabilities,
		lease_station_id = EXCLUDED.lease_station_id,
		lease_expiry = EXCLUDED.lease_expiry,
		fragile = EXCLUDED.fragile,
		gift_wrap = EXCLUDED.gift_wrap,
		claimed_at = EXCLUDED.claimed_at,
		transfer_ref = EXCLUDED.transfer_ref,
		demand_id = EXCLUDED.demand_id,
		work_kind = EXCLUDED.work_kind,
		site_id = EXCLUDED.site_id,
		sku = EXCLUDED.sku,
		quantity = EXCLUDED.quantity,
		source_order_id = EXCLUDED.source_order_id,
		source_line_no = EXCLUDED.source_line_no,
		relocation_plan_id = EXCLUDED.relocation_plan_id,
		relocation_move_seq = EXCLUDED.relocation_move_seq,
		relocation_kind = EXCLUDED.relocation_kind,
		relocation_sku = EXCLUDED.relocation_sku,
		relocation_from_bin = EXCLUDED.relocation_from_bin,
		relocation_to_bin = EXCLUDED.relocation_to_bin,
		relocated_quantity = EXCLUDED.relocated_quantity,
		relocated_from_bin = EXCLUDED.relocated_from_bin,
		relocated_to_bin = EXCLUDED.relocated_to_bin,
		replenishment_request_id = EXCLUDED.replenishment_request_id,
		replenishment_sku = EXCLUDED.replenishment_sku,
		replenishment_from_bin = EXCLUDED.replenishment_from_bin,
		replenishment_to_bin = EXCLUDED.replenishment_to_bin,
		replenishment_quantity = EXCLUDED.replenishment_quantity,
		replenishment_priority = EXCLUDED.replenishment_priority,
		replenished_quantity = EXCLUDED.replenished_quantity,
		replenished_from_bin = EXCLUDED.replenished_from_bin,
		replenished_to_bin = EXCLUDED.replenished_to_bin,
		pick_sku = EXCLUDED.pick_sku,
		pick_quantity = EXCLUDED.pick_quantity,
		pick_unit = EXCLUDED.pick_unit,
		pick_from_bin = EXCLUDED.pick_from_bin,
		pick_site_id = EXCLUDED.pick_site_id,
		picked_eaches = EXCLUDED.picked_eaches,
		break_lpn = EXCLUDED.break_lpn,
		break_sku = EXCLUDED.break_sku,
		break_loose_bin = EXCLUDED.break_loose_bin,
		break_pick_task_id = EXCLUDED.break_pick_task_id,
		work_started_at = EXCLUDED.work_started_at,
		order_site_id = EXCLUDED.order_site_id,
		container_id = EXCLUDED.container_id,
		transport_attempt = EXCLUDED.transport_attempt,
		transport_request_id = EXCLUDED.transport_request_id,
		transport_order_id = EXCLUDED.transport_order_id,
		transport_state = EXCLUDED.transport_state,
		transport_refusal = EXCLUDED.transport_refusal,
		transport_leg_base = EXCLUDED.transport_leg_base,
		shortage_reason = EXCLUDED.shortage_reason,
		shortage_picked_quantity = EXCLUDED.shortage_picked_quantity,
		shortage_bin = EXCLUDED.shortage_bin,
		shortage_sku = EXCLUDED.shortage_sku,
		count_task_id = EXCLUDED.count_task_id,
		count_bin = EXCLUDED.count_bin,
		count_sku = EXCLUDED.count_sku,
		count_reason = EXCLUDED.count_reason,
		counted_quantity = EXCLUDED.counted_quantity,
		equipment_wait_since = EXCLUDED.equipment_wait_since,
		equipment_wait_reported_at = EXCLUDED.equipment_wait_reported_at
`

// taskInsertArgs builds taskInsertSQL's arguments in taskColumns' order: the
// base block, then the relocation, replenishment and pick tails, then
// work_started_at and order_site_id last. It exists so Save spreads one
// built slice into Exec — the inline nested-append form this replaces passed
// the whole slice as a SINGLE argument (the ... landed on an inner append),
// which pgx rejects as "mismatched param and argument count".
func taskInsertArgs(t *task.Task) []any {
	var leaseStationId *string
	var leaseExpiry *time.Time
	if lease := t.Lease(); lease != nil {
		id := string(lease.StationId)
		leaseStationId = &id
		leaseExpiry = &lease.Expiry
	}

	var transferRef, demandId, workKind, siteId, sku *string
	var quantity *int
	if tr := t.Transfer(); tr != nil {
		transferRef, demandId, workKind = nullableString(tr.TransferRef), nullableString(tr.DemandId), nullableString(string(tr.WorkKind))
		siteId, sku = nullableString(tr.SiteId), nullableString(tr.SKU)
		q := tr.Quantity
		quantity = &q
	}

	args := []any{
		string(t.Id()), string(t.Type()), string(t.Status()), t.CPT().Time(), string(t.OrderRef()),
		capabilitiesToSlice(t.RequiredCapabilities()), leaseStationId, leaseExpiry, t.Fragile(), t.GiftWrap(), t.ClaimedAt(),
		transferRef, demandId, workKind, siteId, sku, quantity,
		nullableString(t.SourceOrderId()), nullableLineNo(t.SourceLineNo()),
	}
	args = append(args, relocationColumnsOf(t).values()...)
	args = append(args, replenishmentColumnsOf(t).values()...)
	args = append(args, pickColumnsOf(t).values()...)
	args = append(args, t.WorkStartedAt(), nullableString(t.OrderSiteId()))
	args = append(args, shortageColumnsOf(t).values()...)
	args = append(args, countColumnsOf(t).values()...)
	args = append(args, transportColumnsOf(t).values()...)
	return append(args, equipmentWaitColumnsOf(t).values()...)
}

func (r *TaskRepo) Save(ctx context.Context, t *task.Task) error {
	_, err := querierFrom(ctx, r.pool).Exec(ctx, taskInsertSQL, taskInsertArgs(t)...)
	return err
}

// taskColumns is the column list every INSERT and SELECT of a task uses, in
// scanTask's order. The relocation_* / relocated_* columns (migration 0019,
// ADR 0047) and the replenishment_* / replenished_* columns (migration
// 0020, ADR 0050) and the pick_* / break_* columns (migration 0023, ADR
// 0054; pick_site_id added by migration 0025, ADR 0062) and work_started_at
// (migration 0026, ADR 0064) and order_site_id (migration 0028, ADR 0065)
// and the shortage block (migration 0034, ADR 0080), the transport block (migration 0029, plan 05b) and the
// equipment wait episode (migration 0035, ADR 0079) come last.
const taskColumns = `id, task_type, status, cpt, order_ref, required_capabilities, lease_station_id, lease_expiry, fragile, gift_wrap, claimed_at, ` +
	`transfer_ref, demand_id, work_kind, site_id, sku, quantity, source_order_id, source_line_no, ` +
	`relocation_plan_id, relocation_move_seq, relocation_kind, relocation_sku, relocation_from_bin, relocation_to_bin, ` +
	`relocated_quantity, relocated_from_bin, relocated_to_bin, ` +
	`replenishment_request_id, replenishment_sku, replenishment_from_bin, replenishment_to_bin, replenishment_quantity, replenishment_priority, ` +
	`replenished_quantity, replenished_from_bin, replenished_to_bin, ` +
	`pick_sku, pick_quantity, pick_unit, pick_from_bin, pick_site_id, picked_eaches, break_lpn, break_sku, break_loose_bin, break_pick_task_id, work_started_at, order_site_id, ` +
	`shortage_reason, shortage_picked_quantity, shortage_bin, shortage_sku, ` +
	`count_task_id, count_bin, count_sku, count_reason, counted_quantity, ` +
	`container_id, transport_attempt, transport_request_id, transport_order_id, transport_state, transport_refusal, transport_leg_base, ` +
	`equipment_wait_since, equipment_wait_reported_at`

// FindById reads one task WITH a row lock (FOR UPDATE). Inside a unit of
// work the lock is held to commit, so the read-modify-write of two
// transactions on one task (the MFC fact consumer and the transport
// dispatcher, plan 05b) serialises instead of losing an update: the second
// reader waits, then reads the first one's committed state. Outside a unit of
// work (autocommit) the lock is released at once, so a plain read is not
// slowed. A path that locks several tasks locks them in ascending id order and
// takes the batch row after them (the lease release and CompleteTask, ADR 0076
// decisions 4 and 5), so the lock order cannot deadlock.
func (r *TaskRepo) FindById(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	row := querierFrom(ctx, r.pool).QueryRow(ctx, `
		SELECT `+taskColumns+`
		FROM tasks WHERE id = $1
		FOR UPDATE
	`, string(id))
	t, err := scanTask(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return t, err
}

func (r *TaskRepo) FindClaimableByType(ctx context.Context, taskType task.Type, now time.Time) ([]*task.Task, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT `+taskColumns+`
		FROM tasks
		WHERE task_type = $1
		  AND (status = 'PENDING' OR (status = 'CLAIMED' AND lease_expiry <= $2))
		ORDER BY cpt ASC
	`, string(taskType), now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTasks(rows)
}

// SaveClaim is the compare-and-set behind at-most-once claiming: the
// UPDATE only matches while the row is still claimable at now, so of N
// stations racing for one task exactly one gets RowsAffected == 1. A claim
// ends the task's equipment wait episode (ADR 0079): both stamps clear in the
// same statement.
func (r *TaskRepo) SaveClaim(ctx context.Context, t *task.Task, now time.Time) (bool, error) {
	lease := t.Lease()
	if lease == nil {
		return false, fmt.Errorf("postgres: SaveClaim on task %s with no lease", t.Id())
	}
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
		UPDATE tasks
		SET status = $2, lease_station_id = $3, lease_expiry = $4, claimed_at = $5,
		    equipment_wait_since = NULL, equipment_wait_reported_at = NULL
		WHERE id = $1
		  AND (status = 'PENDING' OR (status = 'CLAIMED' AND lease_expiry <= $6))
	`, string(t.Id()), string(t.Status()), string(lease.StationId), lease.Expiry, t.ClaimedAt(), now)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (r *TaskRepo) FindAllClaimed(ctx context.Context) ([]*task.Task, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT `+taskColumns+`
		FROM tasks WHERE status = 'CLAIMED'
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTasks(rows)
}

// FindClaimedByStation returns the tasks the station holds a lease on,
// expired or not, in ascending id order (COLLATE "C", the order Go sorts
// strings in). A plain read with no lock: the lease release locks the tasks it
// keeps afterwards, in this order, through FindById. The partial index
// idx_tasks_lease_station (migration 0032) serves it.
func (r *TaskRepo) FindClaimedByStation(ctx context.Context, stationId shared.StationId) ([]*task.Task, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT `+taskColumns+`
		FROM tasks WHERE status = 'CLAIMED' AND lease_station_id = $1
		ORDER BY id COLLATE "C"
	`, string(stationId))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTasks(rows)
}

// FindOpenPastCPT returns every Pending, Claimed or AwaitingContainer task
// whose cpt is at or before now, for the CPT-missed sweep (ADR-0025). A
// Completed task is never returned regardless of its CPT — mirrors
// task.Task.IsCPTMissed's own status guard (the CPT clock runs while the
// container is on its way, plan 05b D3).
// FindEquipmentWaitCandidates returns the Pending tasks the stall sweep may have
// to report (ADR 0079): at least one non-empty equipment capability, no report
// in this episode, in ascending id order (COLLATE "C", the order Go sorts
// strings in) after the given id. A plain read with no lock; the sweep locks and
// re-checks each task through FindById.
func (r *TaskRepo) FindEquipmentWaitCandidates(ctx context.Context, after shared.TaskId, limit int) ([]*task.Task, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT `+taskColumns+`
		FROM tasks
		WHERE status = 'PENDING' AND equipment_wait_reported_at IS NULL
		  AND id COLLATE "C" > $1 COLLATE "C"
		  AND EXISTS (SELECT 1 FROM unnest(required_capabilities) c
		              WHERE c LIKE 'access:_%' OR c LIKE 'hu:_%' OR c LIKE 'equip:_%')
		ORDER BY id COLLATE "C"
		LIMIT $2
	`, string(after), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTasks(rows)
}

func (r *TaskRepo) FindOpenPastCPT(ctx context.Context, now time.Time) ([]*task.Task, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT `+taskColumns+`
		FROM tasks
		WHERE status IN ('PENDING', 'CLAIMED', 'AwaitingContainer') AND cpt <= $1
	`, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTasks(rows)
}

func (r *TaskRepo) CountByTypeAndStatus(ctx context.Context, taskType task.Type, status task.Status) (int, error) {
	var count int
	err := querierFrom(ctx, r.pool).QueryRow(ctx, `
		SELECT COUNT(*) FROM tasks WHERE task_type = $1 AND status = $2
	`, string(taskType), string(status)).Scan(&count)
	return count, err
}

// FindPageByOrderRef returns at most limit tasks of orderRef with id > afterId,
// ordered by id (the primary key, so the keyset never skips or repeats).
func (r *TaskRepo) FindPageByOrderRef(ctx context.Context, orderRef shared.OrderRef, afterId shared.TaskId, limit int) ([]*task.Task, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT `+taskColumns+`
		FROM tasks WHERE order_ref = $1 AND id > $2
		ORDER BY id LIMIT $3
	`, string(orderRef), string(afterId), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTasks(rows)
}

func (r *TaskRepo) FindByOrderRef(ctx context.Context, orderRef shared.OrderRef) ([]*task.Task, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT `+taskColumns+`
		FROM tasks WHERE order_ref = $1
	`, string(orderRef))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTasks(rows)
}

// FindBySourceOrderId returns every task released for the upstream order
// sourceOrderId, ordered by id (idx_tasks_source_order_id, migration 0028).
// A NULL source_order_id never matches, so "" finds nothing.
func (r *TaskRepo) FindBySourceOrderId(ctx context.Context, sourceOrderId string) ([]*task.Task, error) {
	if sourceOrderId == "" {
		return nil, nil
	}
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT `+taskColumns+`
		FROM tasks WHERE source_order_id = $1
		ORDER BY id
	`, sourceOrderId)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTasks(rows)
}
