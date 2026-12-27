// Package task implements the Task aggregate: the unit of physical work
// (Pick, Pack, or SLAM) that moves through Pending -> Claimed(leased) ->
// Completed, or has its lease expire back to Pending.
package task

import (
	"errors"
	"math"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// Type is the process path a task belongs to.
type Type string

const (
	Pick     Type = "PICK"
	Pack     Type = "PACK"
	Slam     Type = "SLAM"
	Rebin    Type = "REBIN"
	Dispatch Type = "DISPATCH"
	Arrival  Type = "ARRIVAL"
)

// Status is the lifecycle state of a task.
type Status string

const (
	Pending   Status = "PENDING"
	Claimed   Status = "CLAIMED"
	Completed Status = "COMPLETED"
	// AwaitingContainer: the task's container is being moved out of
	// automated storage by material-flow-control (plan 05b, D3). The task
	// is not claimable until the ContainerArrivedAtStation fact lands;
	// the CPT clock keeps running, exactly as for Pending.
	AwaitingContainer Status = "AwaitingContainer"
	// Shorted: a PICK the picker reported short (ADR 0080). Terminal.
	Shorted Status = "SHORTED"
)

// ErrUnknownType is returned by ParseType for a string that is not one of
// the declared task types.
var ErrUnknownType = errors.New("task: unknown type")

// ErrUnknownStatus is returned by ParseStatus for a string that is not one
// of the declared task statuses.
var ErrUnknownStatus = errors.New("task: unknown status")

// ErrUnknownWorkKind is returned by ParseWorkKind for a string that is not
// one of the declared transfer work kinds.
var ErrUnknownWorkKind = errors.New("task: unknown transfer work kind")

// WorkKind is the kind of inter-warehouse-transfer work a task carries,
// stamped by wes-work-planning at release time (work_kind on WorkReleased's
// optional transfer correlation block). It selects which transfer fact a
// completion publishes — see the transfer-task-facts ADR.
type WorkKind string

const (
	// WorkKindTransferPick is transfer work whose completion reports that
	// the transfer's stock was picked at the origin site.
	WorkKindTransferPick WorkKind = "TRANSFER_PICK"
	// WorkKindTransferDispatch is transfer work whose completion reports
	// that the transfer left the origin site.
	WorkKindTransferDispatch WorkKind = "TRANSFER_DISPATCH"
	// WorkKindTransferArrival is transfer work whose completion reports
	// that the transfer arrived at the destination site.
	WorkKindTransferArrival WorkKind = "TRANSFER_ARRIVAL"
)

// ParseWorkKind validates the wire/persisted string form of a WorkKind.
// Matching is exact (case-sensitive), like ParseType: every writer
// persists the canonical constant.
func ParseWorkKind(value string) (WorkKind, error) {
	switch WorkKind(value) {
	case WorkKindTransferPick, WorkKindTransferDispatch, WorkKindTransferArrival:
		return WorkKind(value), nil
	default:
		return "", ErrUnknownWorkKind
	}
}

// TransferDetails is the optional inter-warehouse-transfer correlation a
// Task carries when it was released for a network-inventory-planning
// transfer rather than a customer order. A nil *TransferDetails means the
// task is not transfer work: it publishes no transfer fact on completion
// and every field here is meaningless for it.
//
// TransferRef is the transfer's own correlation id (network-inventory-
// planning's TransferAllocationRequested transfer_id); DemandId is the
// work-demand reference the release carried (WorkReleased's ref, or an
// explicit demand_id when the producer sends one); SiteId is the site the
// fact is about (origin for pick/dispatch work, destination for arrival
// work — the producer decides); SKU and Quantity are the stock the task
// moves. WorkKind selects the completion fact (TransferPicked /
// TransferDispatched / TransferArrived).
//
// These fields never affect claiming, capability matching or lease
// behaviour — they are pure correlation payload, carried on the task so
// the completion path can publish the fact without a lookup back into
// another context.
type TransferDetails struct {
	TransferRef string
	DemandId    string
	WorkKind    WorkKind
	SiteId      string
	SKU         string
	Quantity    int
}

// ParseType validates the persisted string form of a Type. Matching is
// exact (case-sensitive): every writer persists the canonical constant.
func ParseType(value string) (Type, error) {
	switch Type(value) {
	case Pick, Pack, Slam, Rebin, Dispatch, Arrival, Relocate, Replenish, BreakCase, Count:
		return Type(value), nil
	default:
		return "", ErrUnknownType
	}
}

// ParseStatus validates the persisted string form of a Status.
func ParseStatus(value string) (Status, error) {
	switch Status(value) {
	case Pending, Claimed, Completed, AwaitingContainer, Shorted:
		return Status(value), nil
	default:
		return "", ErrUnknownStatus
	}
}

var (
	// ErrCapabilityMismatch is returned when a station lacks the
	// capabilities required by the task it is trying to claim.
	ErrCapabilityMismatch = errors.New("task: station capabilities do not match required capabilities")
	// ErrAlreadyClaimed is returned when a claim is attempted on a task
	// that already has an active (unexpired) claim — enforces at-most-once.
	ErrAlreadyClaimed = errors.New("task: already claimed")
	// ErrNotClaimed is returned when an operation requiring an active claim
	// (renew, complete) is attempted on a task with no active claim.
	ErrNotClaimed = errors.New("task: not claimed")
	// ErrNotOwner is returned when a station attempts to renew or complete
	// a claim it does not own.
	ErrNotOwner = errors.New("task: station does not own the claim")
	// ErrAlreadyCompleted is returned on any attempt to act on a completed task.
	ErrAlreadyCompleted = errors.New("task: already completed")
)

// Lease represents a time-boxed claim on a task by a station. If not
// confirmed/completed before Expiry, the task returns to Pending.
type Lease struct {
	StationId shared.StationId
	Expiry    time.Time
}

func (l Lease) expired(now time.Time) bool {
	return !now.Before(l.Expiry)
}

// Task is the aggregate root for a unit of Pick, Pack, or SLAM work.
type Task struct {
	id                   shared.TaskId
	taskType             Type
	status               Status
	cpt                  shared.CPT
	orderRef             shared.OrderRef
	requiredCapabilities shared.CapabilitySet
	lease                *Lease
	fragile              bool
	giftWrap             bool
	claimedAt            *time.Time
	// transfer, when non-nil, is the inter-warehouse-transfer correlation
	// this task carries (see TransferDetails). Nil for every non-transfer
	// task — including all tasks created before this field existed.
	transfer *TransferDetails
	// sourceOrderId is the upstream ORDER this task's work was released for
	// (WorkReleased.ref on order-originated work). It is NOT orderRef: for
	// order work orderRef is the per-line work unit id "<order>-line-<n>".
	// Empty for transfer work (its ref is a demand id), for work released
	// without a ref, for tasks created via REST/MCP, and for every task
	// created before this field existed. Published as TaskCompleted.order_ref
	// (audit decision 17, ADR 0040).
	sourceOrderId string
	// sourceLineNo is the 1-based order line this task's work was released
	// for (WorkReleased.line_no on order-originated work; per-line
	// confirm-pick, decision 18, ADR 0041). 0 means unknown: transfer work,
	// a release without line_no, REST/MCP-created tasks, and every task
	// created before this field existed. Never parsed from the
	// "<order>-line-<n>" work unit id. Published as TaskCompleted.line_no.
	sourceLineNo int
	// relocation is the planned slot-plan move a RELOCATE task executes
	// (ADR 0047); nil for every other task. relocationResult is the
	// executed move recorded by CompleteRelocation; nil until then.
	relocation       *RelocationMove
	relocationResult *RelocationResult
	// replenishment is the planned pick-face replenishment move a REPLENISH
	// task executes (ADR 0050); nil for every other task.
	// replenishmentResult is the executed move recorded by
	// CompleteReplenishment; nil until then.
	replenishment       *ReplenishmentMove
	replenishmentResult *ReplenishmentResult
	// pickPlan is what a PICK task released with data.pick asks for (ADR
	// 0054) and pickedEaches the eaches confirmed by scans so far; nil / 0
	// for every other task and for PICK work released without a plan.
	pickPlan     *PickPlan
	pickedEaches int
	// caseBreak is the break a BREAK_CASE task executes (ADR 0054); nil for
	// every other task.
	caseBreak *CaseBreak
	// workStartedAt is when work on this task actually began (ADR 0064):
	// inside a work batch the first member's clock is its claim and each
	// later member's clock starts when the previous stop completes
	// (StartWork). Nil — every task outside a batch, and every row written
	// before migration 0026 — means the work clock is the claim time (see
	// DurationBase), so duration_seconds keeps its exact pre-batching
	// meaning and bytes.
	workStartedAt *time.Time
	// orderSiteId is the fulfillment site the ORDER this task's work was
	// released for named (WorkReleased.site_id on order work, which
	// order-management copies from OrderAllocated.site_id). It is NOT the
	// transfer block's SiteId and NOT the pick plan's SiteId. Empty for
	// transfer work, work released without a site, REST/MCP-created tasks,
	// and every row written before migration 0028. The rebin PACK task
	// inherits it from the order's PICK tasks (ArriveAtRebin), and
	// PackageManifested publishes it as site_id.
	orderSiteId string
	// transport is the task's material-flow-control transport correlation
	// (plan 05b, D5): the container id, attempt counter, order id, state
	// and refusal of the current transport attempt. Zero value (State
	// TransportNone, Attempt 0, empty container id) for every task whose
	// work never engages the transport path — including every task
	// created before this field existed.
	transport Transport
	// shortage is the accepted short-pick report of a SHORTED task (ADR
	// 0080); nil for every other task.
	shortage *PickShortage
	// count is the bin count a COUNT task executes and countedQuantity what
	// the operator reported (ADR 0081); nil for every other task.
	count           *CountWork
	countedQuantity *int
	// wait is the task's current equipment wait episode (ADR 0079): empty
	// unless the stall sweep saw the task waiting for equipment nobody holds.
	wait equipmentWait
}

// New creates a task in the Pending state, ready for the pool. fragile is a
// packing hint stamped by wes-work-planning at release time, sourced from
// inventory-storage's ProductClassification: true if the upstream order
// line was classified Fragile. It does not affect claiming or capability
// matching — a Pack station later derives Package.FragileHandling from it
// (see SealPackage). giftWrap is the same shape of packing hint, stamped by
// wes-work-planning from an explicit gift-wrap request made at
// work-enqueue time (not a product classification) — see ADR-0011. It
// likewise does not affect claiming or capability matching — a Pack
// station later derives Package.GiftWrapRequested from it.
func New(id shared.TaskId, taskType Type, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, fragile bool, giftWrap bool) *Task {
	return &Task{
		id:                   id,
		taskType:             taskType,
		status:               Pending,
		cpt:                  cpt,
		orderRef:             orderRef,
		requiredCapabilities: required,
		fragile:              fragile,
		giftWrap:             giftWrap,
		transport:            Transport{State: TransportNone},
	}
}

// NewTransferTask creates a task in the Pending state carrying an
// inter-warehouse-transfer correlation block. Same construction
// invariants as New; transfer is carried verbatim (the consumer has
// already validated its WorkKind — see ParseWorkKind).
func NewTransferTask(id shared.TaskId, taskType Type, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, fragile bool, giftWrap bool, transfer TransferDetails) *Task {
	t := New(id, taskType, cpt, orderRef, required, fragile, giftWrap)
	cp := transfer
	t.transfer = &cp
	return t
}

// NewRelocationTask creates a Pending RELOCATE task carrying the planned
// move (ADR 0047). Same construction invariants as New; the move was
// validated by NewRelocationMove. Relocation work carries no packing hints.
func NewRelocationTask(id shared.TaskId, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, move RelocationMove) *Task {
	t := New(id, Relocate, cpt, orderRef, required, false, false)
	return t.WithRelocation(&move, nil)
}

// NewReplenishmentTask creates a Pending REPLENISH task carrying the planned
// move (ADR 0050). Same construction invariants as New; the move was
// validated by NewReplenishmentMove. Replenishment work carries no packing
// hints.
func NewReplenishmentTask(id shared.TaskId, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, move ReplenishmentMove) *Task {
	t := New(id, Replenish, cpt, orderRef, required, false, false)
	return t.WithReplenishment(&move, nil)
}

// Rehydrate reconstructs a Task from persisted state without re-validating
// construction invariants (used by repository adapters). claimedAt restores
// the timestamp of the task's current (or most recent) claim, recorded by
// Claim — nil for tasks persisted before this field existed, or that have
// never been claimed.
func Rehydrate(id shared.TaskId, taskType Type, status Status, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, lease *Lease, fragile bool, giftWrap bool, claimedAt *time.Time) *Task {
	return &Task{
		id:                   id,
		taskType:             taskType,
		status:               status,
		cpt:                  cpt,
		orderRef:             orderRef,
		requiredCapabilities: required,
		lease:                lease,
		fragile:              fragile,
		giftWrap:             giftWrap,
		claimedAt:            claimedAt,
		transport:            Transport{State: TransportNone},
	}
}

// RehydrateTransfer is Rehydrate for a task that carries an
// inter-warehouse-transfer correlation block. transfer may be nil, which
// makes this exactly Rehydrate — repos use it uniformly so one read path
// serves both shapes.
func RehydrateTransfer(id shared.TaskId, taskType Type, status Status, cpt shared.CPT, orderRef shared.OrderRef, required shared.CapabilitySet, lease *Lease, fragile bool, giftWrap bool, claimedAt *time.Time, transfer *TransferDetails) *Task {
	t := Rehydrate(id, taskType, status, cpt, orderRef, required, lease, fragile, giftWrap, claimedAt)
	if transfer != nil {
		cp := *transfer
		t.transfer = &cp
	}
	return t
}

func (t *Task) Id() shared.TaskId                          { return t.id }
func (t *Task) Type() Type                                 { return t.taskType }
func (t *Task) Status() Status                             { return t.status }
func (t *Task) CPT() shared.CPT                            { return t.cpt }
func (t *Task) OrderRef() shared.OrderRef                  { return t.orderRef }
func (t *Task) RequiredCapabilities() shared.CapabilitySet { return t.requiredCapabilities }
func (t *Task) Lease() *Lease                              { return t.lease }

// ClaimedAt returns the time the task's current (or most recently active)
// claim started, as recorded by Claim. It is nil for a task that has never
// been claimed, and — deliberately — is NOT cleared by Complete, so
// duration-since-claim can still be computed at completion time (see
// CompleteTask's Kafka enrichment). A task persisted before this field
// existed also reports nil (see Rehydrate).
func (t *Task) ClaimedAt() *time.Time { return t.claimedAt }

// StartWork starts this task's work clock at at — the NextStopClock policy
// of a work batch (ADR 0064): the first member's clock is its claim, each
// later member's clock starts when the previous stop completes. Write-once:
// a second call is a no-op, so a replayed completion can never move an
// already-started clock.
func (t *Task) StartWork(at time.Time) {
	if t.workStartedAt == nil {
		st := at
		t.workStartedAt = &st
	}
}

// WorkStartedAt returns when this task's work clock started, or nil when it
// never did (every task outside a batch, and every row written before
// migration 0026).
func (t *Task) WorkStartedAt() *time.Time { return t.workStartedAt }

// DurationBase is the instant duration_seconds is measured from (ADR 0064):
// the recorded work start when there is one (per-stop timing inside a
// batch), otherwise the claim time — so a task that never entered a batch
// reports exactly the same duration, and the same published bytes, as
// before batching existed. Nil means neither is known (a task never
// claimed); the TaskCompleted payload then omits duration_seconds, exactly
// as today.
func (t *Task) DurationBase() *time.Time {
	if t.workStartedAt != nil {
		return t.workStartedAt
	}
	return t.claimedAt
}

// WithWorkStartedAt stamps the work-start timestamp and returns the task,
// for use when a repository rehydrates the column (migration 0026). nil
// leaves the task without one — the pre-migration shape.
func (t *Task) WithWorkStartedAt(at *time.Time) *Task {
	if at != nil {
		cp := *at
		t.workStartedAt = &cp
	}
	return t
}

// Fragile reports whether this task's upstream order line was classified
// Fragile by inventory-storage's ProductClassification, as stamped by
// wes-work-planning at release time. It is a packing hint for the Pack
// path (see Package.FragileHandling) — it does not gate claiming.
func (t *Task) Fragile() bool { return t.fragile }

// GiftWrap reports whether this task's order was flagged for gift wrap at
// work-enqueue time, as stamped by wes-work-planning onto WorkReleased's
// optional data.gift_wrap field. Unlike Fragile, this is not sourced from
// inventory-storage's ProductClassification — it is a caller-stated
// characteristic of the released work itself. It is a packing hint for the
// Pack path (see Package.GiftWrapRequested) — it does not gate claiming and,
// deliberately unlike hazmat, is never used for station-eligibility/
// capability matching (see ADR-0011).
func (t *Task) GiftWrap() bool { return t.giftWrap }

// Transfer returns the inter-warehouse-transfer correlation block this
// task carries, or nil when this is not transfer work. The returned
// pointer is the task's own — callers must not mutate it.
func (t *Task) Transfer() *TransferDetails { return t.transfer }

// SourceOrderId returns the upstream order this task's work was released
// for, or "" when unknown (see the sourceOrderId field).
func (t *Task) SourceOrderId() string { return t.sourceOrderId }

// WithSourceOrderId stamps the upstream order id and returns the task, for
// use at creation time and when a repository rehydrates the column. An
// empty id leaves the task without one.
func (t *Task) WithSourceOrderId(orderId string) *Task {
	t.sourceOrderId = orderId
	return t
}

// Relocation returns the planned move of a RELOCATE task, or nil for any
// other task. The returned pointer is the task's own: do not mutate it.
func (t *Task) Relocation() *RelocationMove { return t.relocation }

// RelocationResult returns the executed move recorded when a RELOCATE task
// was completed, or nil (not RELOCATE work, or not completed yet).
func (t *Task) RelocationResult() *RelocationResult { return t.relocationResult }

// WithRelocation stamps the planned move and, for a completed task, the
// executed result, and returns the task: used at creation and when a
// repository rehydrates the columns. Both are copied.
func (t *Task) WithRelocation(move *RelocationMove, result *RelocationResult) *Task {
	t.relocation, t.relocationResult = nil, nil
	if move != nil {
		cp := *move
		t.relocation = &cp
	}
	if result != nil {
		cp := *result
		t.relocationResult = &cp
	}
	return t
}

// Replenishment returns the planned move of a REPLENISH task, or nil for any
// other task. The returned pointer is the task's own: do not mutate it.
func (t *Task) Replenishment() *ReplenishmentMove { return t.replenishment }

// ReplenishmentResult returns the executed move recorded when a REPLENISH
// task was completed, or nil (not REPLENISH work, or not completed yet).
func (t *Task) ReplenishmentResult() *ReplenishmentResult { return t.replenishmentResult }

// WithReplenishment stamps the planned move and, for a completed task, the
// executed result, and returns the task: used at creation and when a
// repository rehydrates the columns. Both are copied.
func (t *Task) WithReplenishment(move *ReplenishmentMove, result *ReplenishmentResult) *Task {
	t.replenishment, t.replenishmentResult = nil, nil
	if move != nil {
		cp := *move
		t.replenishment = &cp
	}
	if result != nil {
		cp := *result
		t.replenishmentResult = &cp
	}
	return t
}

// SourceLineNo returns the 1-based order line this task's work was released
// for, or 0 when unknown (see the sourceLineNo field).
func (t *Task) SourceLineNo() int { return t.sourceLineNo }

// WithSourceLineNo stamps the order line number and returns the task, for
// use at creation time and when a repository rehydrates the column. A
// number outside 1..MaxSourceLineNo leaves the line unknown (0): the column
// is a 32-bit INTEGER, so the domain never holds a value the insert would
// reject.
func (t *Task) WithSourceLineNo(lineNo int) *Task {
	if lineNo < 1 || lineNo > MaxSourceLineNo {
		lineNo = 0
	}
	t.sourceLineNo = lineNo
	return t
}

// MaxSourceLineNo is the highest valid order line number (math.MaxInt32):
// the width of the source_line_no column and of the line_no field in the
// WorkReleased and TaskCompleted contracts.
const MaxSourceLineNo = math.MaxInt32

// WithTransport stamps the transport correlation and returns the task, for
// use when a repository rehydrates the columns (migration 0029). The value
// is restored verbatim — rehydration never re-validates construction
// invariants — so a row written before the transport columns exist comes
// back as the zero value (TransportNone, Attempt 0, empty container id).
func (t *Task) WithTransport(tr Transport) *Task {
	t.transport = tr
	return t
}
