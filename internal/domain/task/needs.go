package task

import (
	"errors"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

var (
	// ErrNotEquipmentNeed is returned by AddRequiredCapabilities for a
	// capability outside the equipment namespaces (access:, hu:, equip:):
	// the path capabilities are fixed at creation and are not an equipment
	// need (ADR 0072).
	ErrNotEquipmentNeed = errors.New("task: not an equipment need capability")
	// ErrNeedsFrozen is returned by AddRequiredCapabilities once the task
	// has left Pending: the needs are stamped at creation and never change
	// afterwards (ADR 0072).
	ErrNeedsFrozen = errors.New("task: equipment needs are frozen once the task leaves Pending")
)

// NeedLocations lists the facility-layout locations whose access class and
// handling unit decide what equipment this task needs (ADR 0072): the pick
// face of a PICK task with a plan, the non-empty source and destination of a
// RELOCATE or REPLENISH task, and the loose bin of a BREAK_CASE task. Every
// other task, and a task released without those facts, has none. It is not
// Placement: that one also gates TaskAvailable and must not widen. A bin that
// is not a well-formed location code is listed as is; resolving it is the
// deriver's business.
func (t *Task) NeedLocations() []string {
	var bins []string
	switch t.taskType {
	case Pick:
		if t.pickPlan != nil {
			bins = []string{t.pickPlan.FromBin}
		}
	case Relocate:
		if t.relocation != nil {
			bins = []string{t.relocation.FromBin, t.relocation.ToBin}
		}
	case Replenish:
		if t.replenishment != nil {
			bins = []string{t.replenishment.FromBin, t.replenishment.ToBin}
		}
	case BreakCase:
		if t.caseBreak != nil {
			bins = []string{t.caseBreak.LooseBin}
		}
	}
	out := make([]string, 0, len(bins))
	for _, b := range bins {
		if b != "" {
			out = append(out, b)
		}
	}
	return out
}

// AddRequiredCapabilities adds equipment needs (access:, hu:, equip:) to the
// capabilities a station must hold to claim this task. It is the creation
// seam's door for derived needs: only a Pending task takes them, every
// capability must be in an equipment namespace, and a refused call changes
// nothing. An empty set is a no-op. The set the task was built with is never
// mutated.
func (t *Task) AddRequiredCapabilities(needs shared.CapabilitySet) error {
	if len(needs) == 0 {
		return nil
	}
	if t.status != Pending {
		return ErrNeedsFrozen
	}
	for c := range needs {
		if !c.IsEquipmentNeed() {
			return ErrNotEquipmentNeed
		}
	}
	merged := make(shared.CapabilitySet, len(t.requiredCapabilities)+len(needs))
	for c := range t.requiredCapabilities {
		merged[c] = struct{}{}
	}
	for c := range needs {
		merged[c] = struct{}{}
	}
	t.requiredCapabilities = merged
	return nil
}
