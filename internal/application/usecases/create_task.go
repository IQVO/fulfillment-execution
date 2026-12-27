package usecases

import (
	"context"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// CreateTask puts a new unit of Pick, Pack, or SLAM work into the pool.
type CreateTask struct {
	Tasks     ports.TaskRepo
	Publisher ports.EventPublisher
	Clock     ports.Clock
	NewId     func() shared.TaskId
	// UnitOfWork brackets Save + Publish atomically (ADR 0020). Optional:
	// nil means "no transactional backing" and the two calls run back to
	// back, which is exactly the in-memory / log-publisher configuration.
	UnitOfWork ports.UnitOfWork
	// Transport, when non-nil, engages the transport edge for a task whose
	// creator knows its container (plan 05b). Nil: tasks are created as
	// they always were.
	Transport *RequestTransport
	// Needs, when non-nil, derives the equipment a new task needs from the
	// layout copies before it is saved (ADR 0072). Nil means the policy is
	// off: tasks are created as they always were and no copy is read.
	Needs *NeedsDeriver
}

// Execute creates and persists the task, then publishes TaskCreated. fragile
// is the packing hint sourced from wes-work-planning at release time (itself
// derived from inventory-storage's ProductClassification) — see
// task.New for what it means and does not mean. giftWrap is the analogous
// gift-wrap packing hint, sourced from wes-work-planning's own
// caller-stated WorkReleased.data.gift_wrap (see ADR-0011).
func (uc *CreateTask) Execute(ctx context.Context, taskType task.Type, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, fragile bool, giftWrap bool) (*task.Task, error) {
	id := uc.NewId()
	t := task.New(id, taskType, cpt, orderRef, required, fragile, giftWrap)
	return uc.save(ctx, t, TransportInput{})
}

// ExecuteTransfer is Execute for a task released for an inter-warehouse
// transfer: the task additionally carries the transfer correlation block
// (see task.TransferDetails), which its completion turns into exactly one
// transfer fact. A nil transfer block would make this exactly Execute —
// callers that know they have no transfer correlation should call Execute.
func (uc *CreateTask) ExecuteTransfer(ctx context.Context, taskType task.Type, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, fragile bool, giftWrap bool, transfer *task.TransferDetails) (*task.Task, error) {
	return uc.ExecuteRelease(ctx, taskType, cpt, orderRef, required, fragile, giftWrap, "", 0, transfer)
}

// ExecuteRelease is the general form of Execute/ExecuteTransfer used by the
// WorkReleased consumer: sourceOrderId is the upstream order the release
// was made for (WorkReleased.ref on order-originated work; "" when there is
// none — always "" for transfer work, whose ref is a demand id). The task
// keeps it apart from orderRef (the per-line work unit id) and publishes it
// as TaskCompleted.order_ref (audit decision 17, ADR 0040). sourceLineNo is
// the order line (WorkReleased.line_no; 0 = unknown, always 0 for transfer
// work), published as TaskCompleted.line_no (decision 18, ADR 0041). A nil
// transfer block makes this a plain task.
func (uc *CreateTask) ExecuteRelease(ctx context.Context, taskType task.Type, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, fragile bool, giftWrap bool, sourceOrderId string, sourceLineNo int, transfer *task.TransferDetails) (*task.Task, error) {
	return uc.ExecuteReleaseWithPick(ctx, taskType, cpt, orderRef, required, fragile, giftWrap, sourceOrderId, sourceLineNo, transfer, nil)
}

// ExecuteReleaseWithPick is ExecuteRelease for a PICK release that carries a
// pick plan (WorkReleased.data.pick, ADR 0054): the task is created with the
// plan, so its completion requires the scans to add up to the planned
// quantity. A nil plan makes this identical to ExecuteRelease.
func (uc *CreateTask) ExecuteReleaseWithPick(ctx context.Context, taskType task.Type, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, fragile bool, giftWrap bool, sourceOrderId string, sourceLineNo int, transfer *task.TransferDetails, pick *task.PickPlan) (*task.Task, error) {
	return uc.ExecuteReleaseWithPickAtSite(ctx, taskType, cpt, orderRef, required, fragile, giftWrap, sourceOrderId, sourceLineNo, transfer, pick, "")
}

// ExecuteReleaseWithPickAtSite is ExecuteReleaseWithPick for work whose order
// named a fulfillment site (WorkReleased.site_id, ADR 0065): the task keeps
// it as its order site, and PackageManifested later publishes it as site_id.
// An empty or malformed orderSiteId leaves the task without one, and the
// transfer branch is untouched by it: callers pass "" for transfer work.
func (uc *CreateTask) ExecuteReleaseWithPickAtSite(ctx context.Context, taskType task.Type, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, fragile bool, giftWrap bool, sourceOrderId string, sourceLineNo int, transfer *task.TransferDetails, pick *task.PickPlan, orderSiteId string) (*task.Task, error) {
	return uc.ExecuteReleaseWithPickAtSiteFor(ctx, taskType, cpt, orderRef, required, fragile, giftWrap, sourceOrderId, sourceLineNo, transfer, pick, orderSiteId, TransportInput{})
}

// ExecuteReleaseWithPickAtSiteFor is ExecuteReleaseWithPickAtSite for a
// release whose creator knows the container the work needs (plan 05b): with
// the transport edge live and a goods-to-person pick plan, the task enters
// AwaitingContainer and its transport request is enqueued in the same unit
// of work. A zero TransportInput makes this identical to
// ExecuteReleaseWithPickAtSite.
func (uc *CreateTask) ExecuteReleaseWithPickAtSiteFor(ctx context.Context, taskType task.Type, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, fragile bool, giftWrap bool, sourceOrderId string, sourceLineNo int, transfer *task.TransferDetails, pick *task.PickPlan, orderSiteId string, in TransportInput) (*task.Task, error) {
	id := uc.NewId()
	if transfer == nil {
		t := task.New(id, taskType, cpt, orderRef, required, fragile, giftWrap).WithSourceOrderId(sourceOrderId).WithSourceLineNo(sourceLineNo).WithPickPlan(pick, 0).WithOrderSiteId(orderSiteId)
		return uc.save(ctx, t, in)
	}
	t := task.NewTransferTask(id, taskType, cpt, orderRef, required, fragile, giftWrap, *transfer).WithSourceOrderId(sourceOrderId).WithSourceLineNo(sourceLineNo).WithPickPlan(pick, 0).WithOrderSiteId(orderSiteId)
	return uc.save(ctx, t, in)
}

// ExecuteCaseBreak creates a BREAK_CASE task carrying the sealed-case break
// (ADR 0054), released by the WorkReleased consumer on the BREAK_CASE path.
func (uc *CreateTask) ExecuteCaseBreak(ctx context.Context, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, brk task.CaseBreak) (*task.Task, error) {
	return uc.save(ctx, task.NewCaseBreakTask(uc.NewId(), cpt, orderRef, required, brk), TransportInput{})
}

// ExecuteCount creates a COUNT task (ADR 0081), released by the WorkReleased
// consumer on the COUNT path.
func (uc *CreateTask) ExecuteCount(ctx context.Context, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, work task.CountWork) (*task.Task, error) {
	return uc.save(ctx, task.NewCountTask(uc.NewId(), cpt, orderRef, required, work), TransportInput{})
}

// ExecuteRelocation creates a RELOCATE task carrying the slot-plan move
// (ADR 0047), released by the WorkReleased consumer on the RELOCATE path.
func (uc *CreateTask) ExecuteRelocation(ctx context.Context, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, move task.RelocationMove) (*task.Task, error) {
	return uc.save(ctx, task.NewRelocationTask(uc.NewId(), cpt, orderRef, required, move), TransportInput{})
}

// ExecuteReplenishment creates a REPLENISH task carrying the pick-face
// replenishment move (ADR 0050), released by the WorkReleased consumer on
// the REPLENISH path.
func (uc *CreateTask) ExecuteReplenishment(ctx context.Context, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, move task.ReplenishmentMove) (*task.Task, error) {
	return uc.ExecuteReplenishmentFor(ctx, cpt, orderRef, required, move, TransportInput{})
}

// ExecuteReplenishmentFor is ExecuteReplenishment for a move whose creator
// knows the container (plan 05b): with the transport edge live and the
// move's from_bin an AutomatedStorage slot, the task enters AwaitingContainer
// and its REPLENISH transport request is enqueued in the same unit of work.
func (uc *CreateTask) ExecuteReplenishmentFor(ctx context.Context, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, move task.ReplenishmentMove, in TransportInput) (*task.Task, error) {
	return uc.save(ctx, task.NewReplenishmentTask(uc.NewId(), cpt, orderRef, required, move), in)
}

func (uc *CreateTask) save(ctx context.Context, t *task.Task, in TransportInput) (*task.Task, error) {
	// The needs are stamped while the task is still Pending, before the
	// transport edge may move it to AwaitingContainer, and a failed derivation
	// fails the creation with nothing saved or published.
	if err := uc.Needs.Apply(ctx, t); err != nil {
		return nil, err
	}
	now := uc.Clock.Now()
	var cmd *ports.TransportCommand
	if uc.Transport != nil {
		var err error
		if cmd, err = uc.Transport.Prepare(t, in, now); err != nil {
			return nil, err
		}
	}
	err := atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		if err := uc.Tasks.Save(ctx, t); err != nil {
			return err
		}
		if cmd != nil {
			if err := uc.Transport.Commands.Enqueue(ctx, *cmd); err != nil {
				return err
			}
			// A task waiting for its container is not in the pool yet:
			// TaskAvailable is raised when the container arrives.
			return uc.Publisher.Publish(ctx, shared.NewTaskCreated(t.Id(), now))
		}
		// The task entered the pool: TaskCreated (analytics) and TaskAvailable
		// (integration, ADR 0049) in the same transaction as the Save.
		return uc.Publisher.Publish(ctx, shared.NewTaskCreated(t.Id(), now), shared.NewTaskAvailable(t.Id(), now))
	})
	if err != nil {
		return nil, err
	}
	if cmd != nil {
		uc.Transport.Kick()
	}
	return t, nil
}
