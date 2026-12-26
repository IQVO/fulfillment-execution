package shared

import (
	"slices"
	"time"
)

// TaskWaitingForEquipment is raised once per wait episode when a Pending task
// needs equipment that no usable active session at its site can provide
// (ADR 0077). It is the stall fact of the equipment rule: the task is not
// claimable by anyone until a person signs on to the right unit. It is
// published on both topics; no context consumes it yet.
//
// TaskType, SiteId, the missing capabilities and the CPT are carried so the
// encoders need no task read (a second lock site). Missing is sorted and never
// empty. CPT is nil when the task has none. At is when the sweep reported it
// (published as reported_at).
type TaskWaitingForEquipment struct {
	base
	TaskId   TaskId
	TaskType string
	SiteId   string
	Missing  []string
	CPT      *time.Time
}

// NewTaskWaitingForEquipment builds the fact. missing is copied and sorted; a
// zero cpt is no CPT.
func NewTaskWaitingForEquipment(id TaskId, taskType, siteId string, missing []string, cpt, at time.Time) TaskWaitingForEquipment {
	ev := TaskWaitingForEquipment{
		base: base{Name: "TaskWaitingForEquipment", At: at}, TaskId: id, TaskType: taskType, SiteId: siteId,
		Missing: slices.Sorted(slices.Values(missing)),
	}
	if !cpt.IsZero() {
		ev.CPT = &cpt
	}
	return ev
}
