package usecases

import (
	"context"
	"log/slog"
	"sort"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// LeaseReleaseTrigger is what an applied equipment event REALLY changed in the
// copy (ADR 0076 decision 2). The zero value triggers nothing.
type LeaseReleaseTrigger struct {
	// SessionEnded is set when EndSession reported changed: the sign-off that
	// ended a session.
	SessionEnded *ports.EquipmentSessionEnd
	// UnitUnusable is the unit whose status really changed to one that grants
	// nothing (ports.EquipmentStatusGrants is false); "" when none did.
	UnitUnusable string
}

func (t LeaseReleaseTrigger) none() bool { return t.SessionEnded == nil && t.UnitUnusable == "" }

// ReleaseLeasesWithoutEquipment returns to the pool the leased tasks whose
// equipment the station no longer holds (ADR 0076). It runs INSIDE the unit of
// work of ApplyEquipmentEvent: it opens none of its own, so a failure anywhere
// fails the whole event, the transaction rolls back with the processed-event
// mark, and the consumer retries the message.
//
// Locks are taken for ALL the tasks it will change first, in ascending id
// order under orderedTaskLocks, and only then are batches detached and
// anything saved or published.
type ReleaseLeasesWithoutEquipment struct {
	Tasks    ports.TaskRepo
	Stations ports.StationRepo
	// Batches keeps an open work batch in step with a released member; nil is
	// the configuration without batching.
	Batches   ports.WorkBatchRepo
	Sessions  ports.EquipmentSessions
	Grants    ports.EquipmentGrants
	Publisher ports.EventPublisher
	Clock     ports.Clock
	// Policy is the claim's own policy: off releases nothing and reads nothing,
	// shadow counts what on would release, on releases.
	Policy EquipmentPolicy
	// Observer counts releases and would-be releases; nil records nothing.
	Observer ports.EquipmentReleaseObserver
	Logger   *slog.Logger
}

func (uc *ReleaseLeasesWithoutEquipment) logger() *slog.Logger {
	if uc.Logger != nil {
		return uc.Logger
	}
	return slog.Default()
}

// candidate is a leased task that equipment no longer covers, with the reason.
type candidate struct {
	id       shared.TaskId
	taskType task.Type
	station  shared.StationId
	reason   string
}

// Execute releases what the trigger made uncovered and returns how many tasks
// went back to the pool. Under shadow it returns 0 after counting.
//
// Under shadow nothing is changed, so a failure of the computation never fails
// the equipment event: it is logged at WARN and the event applies (the policy
// that only counts must not be able to stall the copy).
func (uc *ReleaseLeasesWithoutEquipment) Execute(ctx context.Context, trig LeaseReleaseTrigger) (int, error) {
	if !uc.Policy.active() || trig.none() {
		return 0, nil
	}
	n, err := uc.execute(ctx, trig)
	if err != nil && uc.Policy.Mode == EquipmentShadow {
		uc.logger().WarnContext(ctx, "equipment release (shadow): could not compute what policy on would release; the event is applied anyway",
			"error", logSafe(errdesc.Safe(err)))
		return 0, nil
	}
	return n, err
}

func (uc *ReleaseLeasesWithoutEquipment) execute(ctx context.Context, trig LeaseReleaseTrigger) (int, error) {
	now := uc.Clock.Now()
	at := now
	if trig.SessionEnded != nil && trig.SessionEnded.EndedAt.After(at) {
		at = trig.SessionEnded.EndedAt
	}
	affected, err := uc.affectedStations(ctx, trig)
	if err != nil {
		return 0, err
	}
	var cands []candidate
	for _, a := range affected {
		more, err := uc.uncovered(ctx, a, at)
		if err != nil {
			return 0, err
		}
		cands = append(cands, more...)
	}
	if len(cands) == 0 {
		return 0, nil
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].id < cands[j].id })
	if uc.Policy.Mode != EquipmentOn {
		uc.countWouldApply(ctx, cands)
		return 0, nil
	}
	return uc.release(ctx, cands, now)
}

// affected is a station and why it is looked at.
type affected struct {
	station shared.StationId
	reason  string
}

// affectedStations resolves the trigger to stations, ascending, each once. A
// station that lost its session AND whose unit stopped granting is released as
// signed off.
func (uc *ReleaseLeasesWithoutEquipment) affectedStations(ctx context.Context, trig LeaseReleaseTrigger) ([]affected, error) {
	reasons := map[shared.StationId]string{}
	if end := trig.SessionEnded; end != nil {
		st, ok, err := uc.Sessions.StationOfSession(ctx, end.SessionId)
		if err != nil {
			return nil, err
		}
		if ok {
			reasons[st] = shared.LeaseReleaseEquipmentSignedOff
		}
	}
	if trig.UnitUnusable != "" {
		stations, err := uc.Sessions.StationsWithOpenSessionOn(ctx, trig.UnitUnusable)
		if err != nil {
			return nil, err
		}
		for _, st := range stations {
			if _, taken := reasons[st]; !taken {
				reasons[st] = shared.LeaseReleaseEquipmentUnavailable
			}
		}
	}
	out := make([]affected, 0, len(reasons))
	for st, reason := range reasons {
		out = append(out, affected{station: st, reason: reason})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].station < out[j].station })
	return out, nil
}

// uncovered reads the station's leased tasks (no lock) and keeps those whose
// equipment needs the station does not hold at the instant at.
func (uc *ReleaseLeasesWithoutEquipment) uncovered(ctx context.Context, a affected, at time.Time) ([]candidate, error) {
	st, err := uc.Stations.FindById(ctx, a.station)
	if err != nil || st == nil {
		return nil, err
	}
	leased, err := uc.Tasks.FindClaimedByStation(ctx, a.station)
	if err != nil || len(leased) == 0 {
		return nil, err
	}
	held, err := uc.heldBy(ctx, st, at)
	if err != nil {
		return nil, err
	}
	var out []candidate
	for _, t := range leased {
		if uc.needsMissing(t, held) {
			out = append(out, candidate{id: t.Id(), taskType: t.Type(), station: a.station, reason: a.reason})
		}
	}
	return out, nil
}

// heldBy is the union the claimer uses: the registered capabilities plus the
// grants of the station's CURRENT occupant. A station nobody occupies holds
// only what is registered.
func (uc *ReleaseLeasesWithoutEquipment) heldBy(ctx context.Context, st *station.Station, at time.Time) (shared.CapabilitySet, error) {
	if st.Occupant() == nil || uc.Grants == nil {
		return st.Capabilities(), nil
	}
	grants, err := uc.Grants.GrantsFor(ctx, st.Id(), *st.Occupant(), at)
	if err != nil {
		return nil, err
	}
	return union(st.Capabilities(), grants), nil
}

// needsMissing: the task is subject to the policy, needs something in the
// equipment namespaces, and one of those needs is not held. A task that needs
// nothing there is never released.
func (uc *ReleaseLeasesWithoutEquipment) needsMissing(t *task.Task, held shared.CapabilitySet) bool {
	if !uc.Policy.subject(t) {
		return false
	}
	for c := range t.RequiredCapabilities() {
		if c.IsEquipmentNeed() && !held.Contains(c) {
			return true
		}
	}
	return false
}

// release locks every candidate in ascending id order, then returns each
// still-leased one to the pool, detaches its batch member and publishes.
func (uc *ReleaseLeasesWithoutEquipment) release(ctx context.Context, cands []candidate, now time.Time) (int, error) {
	locks := newOrderedTaskLocks(uc.Tasks)
	locked := make([]*task.Task, len(cands))
	for i, c := range cands {
		t, err := locks.lock(ctx, c.id)
		if err != nil {
			return 0, err
		}
		locked[i] = t
	}
	released := 0
	for i, c := range cands {
		t := locked[i]
		if t == nil || t.ReleaseLease(c.station, now) != nil {
			// Gone, completed, expired (the sweep's), re-claimed by another
			// station, or already released: whoever committed first won.
			continue
		}
		if err := uc.publishRelease(ctx, t, c, now); err != nil {
			return released, err
		}
		released++
	}
	return released, nil
}

// publishRelease saves the released task, detaches its batch member and
// publishes the facts, in the order a re-entry reads best: TaskLeaseReleased,
// TaskAvailable, then WorkBatchAbandoned where it applies.
func (uc *ReleaseLeasesWithoutEquipment) publishRelease(ctx context.Context, t *task.Task, c candidate, now time.Time) error {
	batchEvents, err := detachBatchMember(ctx, uc.Batches, t.Id(), now)
	if err != nil {
		return err
	}
	if err := uc.Tasks.Save(ctx, t); err != nil {
		return err
	}
	evts := []shared.DomainEvent{
		shared.NewTaskLeaseReleased(t.Id(), string(t.Type()), c.station, c.reason, now),
		shared.NewTaskAvailable(t.Id(), now),
	}
	if err := uc.Publisher.Publish(ctx, append(evts, batchEvents...)...); err != nil {
		return err
	}
	if uc.Observer != nil {
		uc.Observer.LeaseReleased(ctx, t.Type(), c.reason)
	}
	return nil
}

// countWouldApply is the shadow measurement: what on would have released. It
// reads and locks nothing more and changes nothing; every external value goes
// through logSafe before it reaches a log line.
func (uc *ReleaseLeasesWithoutEquipment) countWouldApply(ctx context.Context, cands []candidate) {
	for _, c := range cands {
		uc.logger().DebugContext(ctx, "equipment release (shadow): policy on would return this lease to the pool",
			"task_id", logSafe(string(c.id)), "station_id", logSafe(string(c.station)),
			"task_type", logSafe(string(c.taskType)), "reason", logSafe(c.reason))
		if uc.Observer != nil {
			uc.Observer.ReleaseWouldApply(ctx, c.taskType, c.reason)
		}
	}
}
