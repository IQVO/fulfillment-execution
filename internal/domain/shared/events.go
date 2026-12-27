package shared

import "time"

// DomainEvent is a past-tense fact raised by an aggregate.
type DomainEvent interface {
	EventName() string
	OccurredAt() time.Time
}

type base struct {
	Name string
	At   time.Time
}

func (b base) EventName() string     { return b.Name }
func (b base) OccurredAt() time.Time { return b.At }

// TaskCreated is raised when a new task enters the pool.
type TaskCreated struct {
	base
	TaskId TaskId
}

func NewTaskCreated(id TaskId, at time.Time) TaskCreated {
	return TaskCreated{base: base{Name: "TaskCreated", At: at}, TaskId: id}
}

// TaskAvailable is raised whenever a task ENTERS or RE-ENTERS the pool
// (ADR 0049): at creation (every path that raises TaskCreated) and when the
// lease-expiry sweep returns a claimed task to Pending. At is the instant the
// task became claimable (published as available_at). It carries only the task
// id: the wire payload is resolved from the just-saved task row inside the use
// case's transaction.
type TaskAvailable struct {
	base
	TaskId TaskId
}

func NewTaskAvailable(id TaskId, at time.Time) TaskAvailable {
	return TaskAvailable{base: base{Name: "TaskAvailable", At: at}, TaskId: id}
}

// TaskClaimed is raised when a station pulls a task from the pool.
type TaskClaimed struct {
	base
	TaskId    TaskId
	StationId StationId
}

func NewTaskClaimed(id TaskId, station StationId, at time.Time) TaskClaimed {
	return TaskClaimed{base: base{Name: "TaskClaimed", At: at}, TaskId: id, StationId: station}
}

// LeaseExpired is raised when an unconfirmed claim's lease times out and the
// task returns to the pool.
type LeaseExpired struct {
	base
	TaskId TaskId
}

func NewLeaseExpired(id TaskId, at time.Time) LeaseExpired {
	return LeaseExpired{base: base{Name: "LeaseExpired", At: at}, TaskId: id}
}

// TaskCompleted is raised when a station finishes a claimed task.
// Relocation is set only when a RELOCATE task completes (ADR 0047): the
// executed slot-plan move, published as TaskCompleted's additive sku,
// from_bin, to_bin, quantity and relocation_ref fields. Replenishment is
// set only when a REPLENISH task completes (ADR 0050): the executed
// replenishment move, published as the same sku, from_bin, to_bin and
// quantity fields plus the additive request_ref. At most one of the two is
// set.
type TaskCompleted struct {
	base
	TaskId        TaskId
	StationId     StationId
	Relocation    *TaskRelocation
	Replenishment *TaskReplenishment
	// Count is set only when a COUNT task completes (ADR 0081).
	Count *TaskCount
}

// TaskCount is the result a COUNT task's TaskCompleted carries: the count
// task reference, the counted bin, the SKU when only one SKU was counted, and
// the counted quantity (0 is an empty bin).
type TaskCount struct {
	Ref             string
	Bin             string
	SKU             string
	CountedQuantity int
}

// TaskReplenishment is the executed move a REPLENISH task's TaskCompleted
// carries: the SKU, the actual source and destination bins, the
// operator-confirmed quantity and the request reference (the replenishment
// request id).
type TaskReplenishment struct {
	SKU        string
	FromBin    string
	ToBin      string
	Quantity   int
	RequestRef string
}

// TaskRelocation is the executed move a RELOCATE task's TaskCompleted
// carries: the SKU, the actual source and destination bins, the
// operator-confirmed quantity and the move reference "<plan_id>:<move_seq>".
type TaskRelocation struct {
	SKU      string
	FromBin  string
	ToBin    string
	Quantity int
	Ref      string
}

func NewTaskCompleted(id TaskId, station StationId, at time.Time) TaskCompleted {
	return TaskCompleted{base: base{Name: "TaskCompleted", At: at}, TaskId: id, StationId: station}
}

// NewRelocationTaskCompleted is NewTaskCompleted for a RELOCATE task: it
// carries the executed move (a copy of r).
func NewRelocationTaskCompleted(id TaskId, station StationId, at time.Time, r TaskRelocation) TaskCompleted {
	e := NewTaskCompleted(id, station, at)
	e.Relocation = &r
	return e
}

// NewReplenishmentTaskCompleted is NewTaskCompleted for a REPLENISH task: it
// carries the executed move (a copy of r).
func NewReplenishmentTaskCompleted(id TaskId, station StationId, at time.Time, r TaskReplenishment) TaskCompleted {
	e := NewTaskCompleted(id, station, at)
	e.Replenishment = &r
	return e
}

// NewCountTaskCompleted is NewTaskCompleted for a COUNT task: it carries the
// count result (a copy of c).
func NewCountTaskCompleted(id TaskId, station StationId, at time.Time, c TaskCount) TaskCompleted {
	e := NewTaskCompleted(id, station, at)
	e.Count = &c
	return e
}

// ItemPicked is raised when a Pick task records an item retrieved into a tote:
// once per ACCEPTED pick scan (ADR 0069), never from CompleteTask. One scan is
// one occurrence, however many eaches it added.
type ItemPicked struct {
	base
	TaskId TaskId
	// Scan is what the accepted scan recorded; nil on the legacy thin form
	// built by NewItemPicked.
	Scan *ItemPickedScan
}

// ItemPickedScan is the detail of one accepted pick scan carried by
// ItemPicked (ADR 0069). Quantities are in eaches (ADR 0054).
type ItemPickedScan struct {
	SKU  string
	GTIN string
	// Level is the scanned pack level: "EACH" or "CASE".
	Level string
	// AddedEaches is what this scan added: count, or count x unitsPerPack.
	AddedEaches int
	// PickedEaches is the eaches confirmed so far, including this scan.
	PickedEaches int
	// PlannedEaches is the pick plan's quantity.
	PlannedEaches int
}

// NewItemPicked builds the thin ItemPicked: the task only, no scan detail.
func NewItemPicked(id TaskId, at time.Time) ItemPicked {
	return ItemPicked{base: base{Name: "ItemPicked", At: at}, TaskId: id}
}

// NewItemPickedScan builds the ItemPicked of one accepted pick scan,
// carrying a copy of its detail.
func NewItemPickedScan(id TaskId, at time.Time, detail ItemPickedScan) ItemPicked {
	e := NewItemPicked(id, at)
	e.Scan = &detail
	return e
}

// WorkBatchMemberFact is one member of a WorkBatch snapshot as carried by
// WorkBatchFormed (ADR 0063): the task, its 1-based visit order (D6) and its
// cart compartment.
type WorkBatchMemberFact struct {
	TaskId      TaskId
	StopSeq     int
	Compartment int
}

// WorkBatchFormed is raised when a station's work batch forms at assignment
// time (ADR 0063): the anchor plus its companions, all inside the anchor's
// one priority band. Analytics-only consumer for now.
type WorkBatchFormed struct {
	base
	BatchId   BatchId
	StationId StationId
	// Cpt is the batch's priority-band instant (the anchor's CPT).
	Cpt time.Time
	// Members is the formation snapshot in stop order.
	Members []WorkBatchMemberFact
	// Version is the aggregate version at formation (1).
	Version int64
}

// NewWorkBatchFormed builds the formation event; at is the formation instant
// (also published as formed_at).
func NewWorkBatchFormed(id BatchId, station StationId, cpt time.Time, members []WorkBatchMemberFact, version int64, at time.Time) WorkBatchFormed {
	return WorkBatchFormed{base: base{Name: "WorkBatchFormed", At: at}, BatchId: id, StationId: station, Cpt: cpt, Members: members, Version: version}
}

// WorkBatchCompleted is raised when the last open member of a batch
// completes: the walk is over and walk_seconds is measurable (ADR 0063).
type WorkBatchCompleted struct {
	base
	BatchId     BatchId
	StationId   StationId
	MemberCount int
	WalkSeconds int64
	// Version is the aggregate version at completion.
	Version int64
}

// NewWorkBatchCompleted builds the completion event; at is the last member's
// completion instant (also published as completed_at).
func NewWorkBatchCompleted(id BatchId, station StationId, memberCount int, walkSeconds int64, version int64, at time.Time) WorkBatchCompleted {
	return WorkBatchCompleted{base: base{Name: "WorkBatchCompleted", At: at}, BatchId: id, StationId: station, MemberCount: memberCount, WalkSeconds: walkSeconds, Version: version}
}

// WorkBatchAbandoned is raised when the last open member of a batch leaves
// it (lease expired, task returned to the pool) without completing: nothing
// is waiting on the batch anymore (ADR 0063).
type WorkBatchAbandoned struct {
	base
	BatchId     BatchId
	StationId   StationId
	MemberCount int
	// Version is the aggregate version at abandonment.
	Version int64
}

// NewWorkBatchAbandoned builds the abandonment event; at is the last
// member's detach instant (also published as abandoned_at).
func NewWorkBatchAbandoned(id BatchId, station StationId, memberCount int, version int64, at time.Time) WorkBatchAbandoned {
	return WorkBatchAbandoned{base: base{Name: "WorkBatchAbandoned", At: at}, BatchId: id, StationId: station, MemberCount: memberCount, Version: version}
}

// PackageSealed is raised when a package's contents are scanned and it is sealed.
//
// OwnContainer is nil for an ordinary (cartonised) package. When the package
// ships in its own container (ADR 0056) it carries where the container comes
// from and its measures, so the analytics fact says the case was the
// shipping container; it is nil-checked by the encoder so the ordinary
// payload stays byte-identical.
type PackageSealed struct {
	base
	PackageId    PackageId
	OwnContainer *OwnContainerFact
}

// OwnContainerFact is the ship-in-own-container part of PackageSealed:
// Source is the container source ("CASE"), GTIN the case GTIN, and the
// measures are millimetres and grams copied from the case level at seal time.
type OwnContainerFact struct {
	Source   string
	GTIN     string
	LengthMM int
	WidthMM  int
	HeightMM int
	WeightG  int
}

func NewPackageSealed(id PackageId, at time.Time) PackageSealed {
	return PackageSealed{base: base{Name: "PackageSealed", At: at}, PackageId: id}
}

// NewPackageSealedInOwnContainer is PackageSealed for a package that ships in
// its own container (ADR 0056).
func NewPackageSealedInOwnContainer(id PackageId, c OwnContainerFact, at time.Time) PackageSealed {
	e := NewPackageSealed(id, at)
	e.OwnContainer = &c
	return e
}

// WeightDiscrepancyDetected is raised when SLAM finds actual weight outside tolerance.
type WeightDiscrepancyDetected struct {
	base
	PackageId      PackageId
	ExpectedWeight float64
	ActualWeight   float64
}

func NewWeightDiscrepancyDetected(id PackageId, expected, actual float64, at time.Time) WeightDiscrepancyDetected {
	return WeightDiscrepancyDetected{
		base:           base{Name: "WeightDiscrepancyDetected", At: at},
		PackageId:      id,
		ExpectedWeight: expected,
		ActualWeight:   actual,
	}
}

// LabelApplied is raised when SLAM passes the weigh-check and applies the shipping label.
type LabelApplied struct {
	base
	PackageId PackageId
}

func NewLabelApplied(id PackageId, at time.Time) LabelApplied {
	return LabelApplied{base: base{Name: "LabelApplied", At: at}, PackageId: id}
}

// PackageDiverted is raised when a package fails the SLAM weigh-check and is
// routed off the standard path instead of being labeled.
type PackageDiverted struct {
	base
	PackageId PackageId
}

func NewPackageDiverted(id PackageId, at time.Time) PackageDiverted {
	return PackageDiverted{base: base{Name: "PackageDiverted", At: at}, PackageId: id}
}

// ItemArrivedAtRebin is raised when one required line of an order reaches
// the Rebin path — the consolidation fan-in fact. OrderRef identifies the
// order; LineId identifies which required line arrived (see
// consolidation.OrderConsolidation).
type ItemArrivedAtRebin struct {
	base
	OrderRef OrderRef
	LineId   string
}

func NewItemArrivedAtRebin(orderRef OrderRef, lineId string, at time.Time) ItemArrivedAtRebin {
	return ItemArrivedAtRebin{base: base{Name: "ItemArrivedAtRebin", At: at}, OrderRef: orderRef, LineId: lineId}
}

// OrderConsolidated is raised when every required line for an order has
// arrived at Rebin — the trigger for creating that order's PACK task.
type OrderConsolidated struct {
	base
	OrderRef OrderRef
}

func NewOrderConsolidated(orderRef OrderRef, at time.Time) OrderConsolidated {
	return OrderConsolidated{base: base{Name: "OrderConsolidated", At: at}, OrderRef: orderRef}
}

// TaskCPTMissed is raised by the CPT-missed sweep (see
// usecases.SweepCPTMisses, ADR-0025) for a task still open (Pending or
// Claimed — see Task.IsCPTMissed) at or past its CPT deadline. OrderRef
// identifies the affected order/shipment-group for order-management's
// RepromiseOrder consumer (ADR 0014 §5) to key its recompute on; TaskType
// and CPT are carried so a future consumer can reason about which leg
// missed and by how much without a repo lookup back into this service.
//
// By design this event RE-FIRES on every sweep pass for as long as the
// task remains open past its CPT — the sweep does not track "already
// reported" state (see ADR-0025 and order-management's ADR 0014 §5, which
// explicitly designs its RepromiseOrder consumer to be idempotent on
// (orderId, sourceEventId) "because fulfillment-execution's missed-CPT
// sweep will re-emit on every pass").
type TaskCPTMissed struct {
	base
	TaskId   TaskId
	OrderRef OrderRef
	TaskType string
	CPT      time.Time
}

func NewTaskCPTMissed(id TaskId, orderRef OrderRef, taskType string, cpt time.Time, at time.Time) TaskCPTMissed {
	return TaskCPTMissed{
		base:     base{Name: "TaskCPTMissed", At: at},
		TaskId:   id,
		OrderRef: orderRef,
		TaskType: taskType,
		CPT:      cpt,
	}
}

// PackageManifested is raised alongside LabelApplied when a package passes
// its SLAM weigh-check (see usecases.RunSlam, ADR-0025) — the "SLAM pass"
// half of order-management ADR 0014 §5's promise feedback loop. A
// diverted package (weight outside tolerance) was NOT manifested and does
// not raise this event. OrderRef identifies the affected order for
// RepromiseOrder to key its recompute on.
//
// WeightG is the actual SLAM weigh-check measurement in grams (ADR 0061):
// the ship-correlation fact outbound-shipping needs on the wire. Zero
// means "not recorded" and is omitted from the payload.
type PackageManifested struct {
	base
	PackageId PackageId
	OrderRef  OrderRef
	WeightG   float64
	// Lines is what the package holds and Container the own container it
	// ships in (ADR 0077); both nil when unknown.
	Lines     []PackageLine
	Container *OwnContainerFact
}

// PackageLine is one SKU and its quantity in eaches inside a package.
type PackageLine struct {
	SKU      string
	Quantity int
}

// WithContents returns the manifest carrying the package's lines and own
// container (ADR 0077); nil leaves either unknown.
func (e PackageManifested) WithContents(lines []PackageLine, container *OwnContainerFact) PackageManifested {
	e.Lines, e.Container = lines, container
	return e
}

func NewPackageManifested(id PackageId, orderRef OrderRef, at time.Time) PackageManifested {
	return NewPackageManifestedWithWeight(id, orderRef, 0, at)
}

// NewPackageManifestedWithWeight is NewPackageManifested carrying the
// actual SLAM weight (grams). RunSlam, the only raiser, passes the
// measured actualWeight; the plain constructor remains for callers that
// have no measurement (tests, and pre-ADR-0061 shapes).
func NewPackageManifestedWithWeight(id PackageId, orderRef OrderRef, weightG float64, at time.Time) PackageManifested {
	return PackageManifested{base: base{Name: "PackageManifested", At: at}, PackageId: id, OrderRef: orderRef, WeightG: weightG}
}

// TransferFact is the interface of the three inter-warehouse-transfer
// facts a transfer task's completion publishes (see the transfer-task-
// facts ADR). It exists so the Kafka publisher (and tests) can treat the
// selected fact uniformly while each concrete type keeps its own
// EventName.
type TransferFact interface {
	DomainEvent
	// TransferDetails returns the correlation the fact carries on the wire.
	TransferDetails() TaskTransferDetails
}

// TaskTransferDetails is the wire payload of a transfer fact — exactly the
// correlation block the completed Task carried, stamped at release time.
// It lives in shared (not task) because the domain events below and the
// Kafka payload type need it without importing the task package.
type TaskTransferDetails struct {
	TransferRef string
	DemandId    string
	WorkUnitId  string
	WorkKind    string
	SiteId      string
	SKU         string
	Quantity    int
}

// TransferPicked is raised when a task carrying a TRANSFER_PICK work kind
// completes: the transfer's stock was picked at the origin site. Consumed
// by inventory-planning's transfer saga to advance Picking -> Dispatched.
type TransferPicked struct {
	base
	TaskId TaskId
	TaskTransferDetails
}

func NewTransferPicked(id TaskId, d TaskTransferDetails, at time.Time) TransferPicked {
	return TransferPicked{base: base{Name: "TransferPicked", At: at}, TaskId: id, TaskTransferDetails: d}
}

// TransferDispatched is raised when a task carrying a TRANSFER_DISPATCH
// work kind completes: the transfer left the origin site. Consumed by
// inventory-planning's transfer saga to advance Dispatched -> InTransit.
type TransferDispatched struct {
	base
	TaskId TaskId
	TaskTransferDetails
}

func NewTransferDispatched(id TaskId, d TaskTransferDetails, at time.Time) TransferDispatched {
	return TransferDispatched{base: base{Name: "TransferDispatched", At: at}, TaskId: id, TaskTransferDetails: d}
}

// TransferArrived is raised when a task carrying a TRANSFER_ARRIVAL work
// kind completes: the transfer reached the destination site. Consumed by
// inventory-planning's transfer saga to advance InTransit -> Arrived and
// by destination receipt/stow correlation.
type TransferArrived struct {
	base
	TaskId TaskId
	TaskTransferDetails
}

func NewTransferArrived(id TaskId, d TaskTransferDetails, at time.Time) TransferArrived {
	return TransferArrived{base: base{Name: "TransferArrived", At: at}, TaskId: id, TaskTransferDetails: d}
}

// TransferDetails implements TransferFact.
func (e TransferPicked) TransferDetails() TaskTransferDetails { return e.TaskTransferDetails }

// TransferDetails implements TransferFact.
func (e TransferDispatched) TransferDetails() TaskTransferDetails { return e.TaskTransferDetails }

// TransferDetails implements TransferFact.
func (e TransferArrived) TransferDetails() TaskTransferDetails { return e.TaskTransferDetails }
