package task

import (
	"errors"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

var (
	// ErrNotPending is returned by NoteEquipmentWait and ReportEquipmentWait
	// for a task that is not Pending: only a task in the pool waits for
	// equipment (ADR 0077 decision 2). An AwaitingContainer task belongs to
	// the transport saga and is not Pending either.
	ErrNotPending = errors.New("task: not pending")
	// ErrEquipmentWaitNotNoted is returned by ReportEquipmentWait for a task
	// the sweep has not yet seen waiting: the grace period counts from that
	// first sighting (ADR 0077 decision 4).
	ErrEquipmentWaitNotNoted = errors.New("task: equipment wait not noted yet")
	// ErrEquipmentWaitReported is returned by ReportEquipmentWait when this
	// wait episode was already reported: once per episode (ADR 0077
	// decision 5).
	ErrEquipmentWaitReported = errors.New("task: equipment wait already reported")
)

// equipmentWait is a task's current wait episode for equipment nobody holds
// (ADR 0077): when the stall sweep first saw the task uncovered, and when it
// reported it. Both are nil for a task that is not waiting. The episode is the
// task's stay in Pending: it ends, and both clear, when the task is claimed,
// released or its lease expires.
type equipmentWait struct {
	since, reported *time.Time
}

// EquipmentNeeds is the part of the task's required capabilities that lies in
// the equipment namespaces (access:, hu:, equip:); a new set, nil-safe.
func (t *Task) EquipmentNeeds() shared.CapabilitySet {
	out := make(shared.CapabilitySet)
	for c := range t.requiredCapabilities {
		if c.IsEquipmentNeed() {
			out[c] = struct{}{}
		}
	}
	return out
}

// EquipmentWaitSince is when the stall sweep first found the task waiting for
// equipment nobody holds in this episode; nil when it has not.
func (t *Task) EquipmentWaitSince() *time.Time { return t.wait.since }

// EquipmentWaitReportedAt is when this episode was reported as a stall; nil
// when it was not.
func (t *Task) EquipmentWaitReportedAt() *time.Time { return t.wait.reported }

// WithEquipmentWait restores the persisted episode (repository adapters). It
// copies the times and returns the task.
func (t *Task) WithEquipmentWait(since, reported *time.Time) *Task {
	t.wait = equipmentWait{since: copyTime(since), reported: copyTime(reported)}
	return t
}

func copyTime(v *time.Time) *time.Time {
	if v == nil {
		return nil
	}
	c := *v
	return &c
}

// NoteEquipmentWait records the first sighting of the wait; a later call in
// the same episode keeps the first. Only a Pending task waits.
func (t *Task) NoteEquipmentWait(now time.Time) error {
	if t.status != Pending {
		return ErrNotPending
	}
	if t.wait.since == nil {
		t.wait.since = copyTime(&now)
	}
	return nil
}

// EquipmentWaitDue reports whether the task was seen waiting at least grace
// ago and has not been reported: the moment the sweep reports it. The
// boundary is inclusive, like every deadline in this aggregate.
func (t *Task) EquipmentWaitDue(now time.Time, grace time.Duration) bool {
	if t.status != Pending || t.wait.since == nil || t.wait.reported != nil {
		return false
	}
	return !now.Before(t.wait.since.Add(grace))
}

// ReportEquipmentWait marks this episode as reported at now. It refuses a task
// that is not Pending, one never seen waiting and one already reported, and
// changes nothing when it refuses.
func (t *Task) ReportEquipmentWait(now time.Time) error {
	switch {
	case t.status != Pending:
		return ErrNotPending
	case t.wait.since == nil:
		return ErrEquipmentWaitNotNoted
	case t.wait.reported != nil:
		return ErrEquipmentWaitReported
	}
	t.wait.reported = copyTime(&now)
	return nil
}

// ClearEquipmentWaitSince forgets the first sighting of an unreported task
// that was found covered again, so a flap restarts the grace. A report is
// never erased this way: only the end of the episode does that.
func (t *Task) ClearEquipmentWaitSince() {
	if t.wait.reported == nil {
		t.wait.since = nil
	}
}

// endEquipmentWait is the end of the episode: a claim, a release and a lease
// expiry all call it, so the next return to Pending starts a new one.
func (t *Task) endEquipmentWait() { t.wait = equipmentWait{} }
