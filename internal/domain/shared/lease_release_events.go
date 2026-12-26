package shared

import "time"

// The reasons a lease is released by this service rather than by its holder
// or by the clock (ADR 0076). They are the wire vocabulary of
// TaskLeaseReleased.reason.
const (
	// LeaseReleaseEquipmentUnavailable: the unit that gave the station the
	// equipment a task needs left service (a status that grants nothing).
	LeaseReleaseEquipmentUnavailable = "EQUIPMENT_UNAVAILABLE"
	// LeaseReleaseEquipmentSignedOff: the person at the station signed off
	// the equipment a task needs.
	LeaseReleaseEquipmentSignedOff = "EQUIPMENT_SIGNED_OFF"
)

// TaskLeaseReleased is raised when this service returns a leased task to the
// pool because the equipment it needs went away from the station (ADR 0076).
// It undoes "this task is mine", so it is published on both topics; TaskAvailable
// follows it for the re-entry into the pool. No context consumes it yet.
//
// TaskType is carried so the encoders need no task read (a second lock site).
// At is when the release happened (published as released_at).
type TaskLeaseReleased struct {
	base
	TaskId    TaskId
	TaskType  string
	StationId StationId
	Reason    string
}

// NewTaskLeaseReleased builds the fact; reason is one of the LeaseRelease*
// constants.
func NewTaskLeaseReleased(id TaskId, taskType string, station StationId, reason string, at time.Time) TaskLeaseReleased {
	return TaskLeaseReleased{base: base{Name: "TaskLeaseReleased", At: at}, TaskId: id, TaskType: taskType, StationId: station, Reason: reason}
}
