// Package memory provides thread-safe in-memory implementations of every
// outbound port. They are TEST DOUBLES for the unit and BDD tests: no cmd/**
// binary imports this package (internal/architecture
// TestRuntimeBinaryHasNoInMemoryAdapters); the shipped binaries run on real
// Postgres and real Kafka only. The production wall clock lives in
// internal/adapters/outbound/system.
package memory

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// TaskRepo is a thread-safe in-memory implementation of ports.TaskRepo.
type TaskRepo struct {
	mu    sync.RWMutex
	tasks map[shared.TaskId]*task.Task
	// persisted records each task's claim state as of its last Save /
	// SaveClaim. tasks holds live pointers that a use case mutates before
	// saving, so SaveClaim's compare-and-set must compare against this
	// snapshot, exactly like the Postgres row it stands in for.
	persisted map[shared.TaskId]claimSnapshot
}

type claimSnapshot struct {
	status      task.Status
	leaseExpiry *time.Time
}

func snapshotOf(t *task.Task) claimSnapshot {
	snap := claimSnapshot{status: t.Status()}
	if l := t.Lease(); l != nil {
		e := l.Expiry
		snap.leaseExpiry = &e
	}
	return snap
}

func (s claimSnapshot) claimable(now time.Time) bool {
	if s.status == task.Pending {
		return true
	}
	return s.status == task.Claimed && s.leaseExpiry != nil && !now.Before(*s.leaseExpiry)
}

// NewTaskRepo constructs an empty TaskRepo.
func NewTaskRepo() *TaskRepo {
	return &TaskRepo{tasks: make(map[shared.TaskId]*task.Task), persisted: make(map[shared.TaskId]claimSnapshot)}
}

func (r *TaskRepo) Save(_ context.Context, t *task.Task) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tasks[t.Id()] = cloneTask(t)
	r.persisted[t.Id()] = snapshotOf(t)
	return nil
}

// SaveClaim implements ports.TaskRepo's compare-and-set claim.
func (r *TaskRepo) SaveClaim(_ context.Context, t *task.Task, now time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if snap, ok := r.persisted[t.Id()]; ok && !snap.claimable(now) {
		return false, nil
	}
	r.tasks[t.Id()] = cloneTask(t)
	r.persisted[t.Id()] = snapshotOf(t)
	return true, nil
}

func (r *TaskRepo) FindById(_ context.Context, id shared.TaskId) (*task.Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	t, ok := r.tasks[id]
	if !ok {
		return nil, nil
	}
	return cloneTask(t), nil
}

func (r *TaskRepo) FindClaimableByType(_ context.Context, taskType task.Type, now time.Time) ([]*task.Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []*task.Task
	for _, t := range r.tasks {
		if t.Type() != taskType {
			continue
		}
		if t.IsAvailable(now) {
			result = append(result, cloneTask(t))
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].CPT().Time().Equal(result[j].CPT().Time()) {
			// Deterministic within one priority band: the map iteration
			// order behind this slice is random, and FormWorkBatch's
			// anchor-equivalence guarantee (ADR 0063) is asserted by
			// comparing two identically-seeded pools — both must see the
			// same within-band order.
			return result[i].Id() < result[j].Id()
		}
		return result[i].CPT().Before(result[j].CPT())
	})
	return result, nil
}

func (r *TaskRepo) FindAllClaimed(_ context.Context) ([]*task.Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []*task.Task
	for _, t := range r.tasks {
		if t.Status() == task.Claimed {
			result = append(result, cloneTask(t))
		}
	}
	return result, nil
}

// FindClaimedByStation implements ports.TaskRepo: the tasks the station
// holds a lease on, expired or not, in ascending id order.
func (r *TaskRepo) FindClaimedByStation(_ context.Context, stationId shared.StationId) ([]*task.Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []*task.Task
	for _, t := range r.tasks {
		if t.Status() == task.Claimed && t.Lease() != nil && t.Lease().StationId == stationId {
			result = append(result, cloneTask(t))
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Id() < result[j].Id() })
	return result, nil
}

// FindEquipmentWaitCandidates implements ports.TaskRepo: the Pending tasks with
// an equipment need and no report in this episode, ascending by id after the
// given id, at most limit of them (ADR 0079).
func (r *TaskRepo) FindEquipmentWaitCandidates(_ context.Context, after shared.TaskId, limit int) ([]*task.Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []*task.Task
	for _, t := range r.tasks {
		if t.Status() == task.Pending && t.Id() > after && t.EquipmentWaitReportedAt() == nil && len(t.EquipmentNeeds()) > 0 {
			result = append(result, cloneTask(t))
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Id() < result[j].Id() })
	if limit >= 0 && len(result) > limit {
		result = result[:limit]
	}
	return result, nil
}

// FindOpenPastCPT returns every Pending or Claimed task whose CPT is at or
// before now, for the CPT-missed sweep (ADR-0025).
func (r *TaskRepo) FindOpenPastCPT(_ context.Context, now time.Time) ([]*task.Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []*task.Task
	for _, t := range r.tasks {
		if t.IsCPTMissed(now) {
			result = append(result, cloneTask(t))
		}
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Id() < result[j].Id()
	})
	return result, nil
}

func (r *TaskRepo) CountByTypeAndStatus(_ context.Context, taskType task.Type, status task.Status) (int, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	count := 0
	for _, t := range r.tasks {
		if t.Type() == taskType && t.Status() == status {
			count++
		}
	}
	return count, nil
}

// FindPageByOrderRef mirrors the Postgres keyset page: id > afterId, by id.
func (r *TaskRepo) FindPageByOrderRef(ctx context.Context, orderRef shared.OrderRef, afterId shared.TaskId, limit int) ([]*task.Task, error) {
	all, _ := r.FindByOrderRef(ctx, orderRef)
	var page []*task.Task
	for _, t := range all {
		if t.Id() > afterId && len(page) < limit {
			page = append(page, t)
		}
	}
	return page, nil
}

func (r *TaskRepo) FindByOrderRef(_ context.Context, orderRef shared.OrderRef) ([]*task.Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []*task.Task
	for _, t := range r.tasks {
		if t.OrderRef() == orderRef {
			result = append(result, cloneTask(t))
		}
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Id() < result[j].Id()
	})
	return result, nil
}

// FindBySourceOrderId returns copies of every task released for the upstream
// order sourceOrderId, ordered by id like the Postgres query. "" matches
// nothing: a task with no source order is not found by it.
func (r *TaskRepo) FindBySourceOrderId(_ context.Context, sourceOrderId string) ([]*task.Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []*task.Task
	if sourceOrderId == "" {
		return result, nil
	}
	for _, t := range r.tasks {
		if t.SourceOrderId() == sourceOrderId {
			result = append(result, cloneTask(t))
		}
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Id() < result[j].Id()
	})
	return result, nil
}

// cloneTask returns an independent copy of t, the way every Postgres read
// rehydrates a fresh aggregate. Handing callers the stored pointer let two
// concurrent ClaimNext calls mutate ONE task (a data race, and a claim
// race no real database would exhibit).
func cloneTask(t *task.Task) *task.Task {
	var lease *task.Lease
	if l := t.Lease(); l != nil {
		cp := *l
		lease = &cp
	}
	var claimedAt *time.Time
	if c := t.ClaimedAt(); c != nil {
		cp := *c
		claimedAt = &cp
	}
	var transfer *task.TransferDetails
	if tr := t.Transfer(); tr != nil {
		cp := *tr
		transfer = &cp
	}
	return task.RehydrateTransfer(t.Id(), t.Type(), t.Status(), t.CPT(), t.OrderRef(), t.RequiredCapabilities(), lease, t.Fragile(), t.GiftWrap(), claimedAt, transfer).WithSourceOrderId(t.SourceOrderId()).WithSourceLineNo(t.SourceLineNo()).
		WithRelocation(t.Relocation(), t.RelocationResult()).WithReplenishment(t.Replenishment(), t.ReplenishmentResult()).
		WithPickPlan(t.PickPlan(), t.PickedEaches()).WithCaseBreak(t.CaseBreak()).WithWorkStartedAt(t.WorkStartedAt()).WithOrderSiteId(t.OrderSiteId()).
		WithTransport(t.Transport()).WithEquipmentWait(t.EquipmentWaitSince(), t.EquipmentWaitReportedAt()).
		WithCount(t.Count(), t.CountedQuantity())
}
