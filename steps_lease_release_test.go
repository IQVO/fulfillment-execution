package main_test

// Step definitions for the lease release (ADR 0076): the equipment events go
// through the real consumer and ApplyEquipmentEvent, whose release runs over the
// world's own repositories, so the task, the batch and the published facts are
// the ones the use cases produce.

import (
	"fmt"

	"github.com/cucumber/godog"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

func (w *world) signOffIsDeliveredAgain() error {
	raw, ok := w.equipment.last["EquipmentSignedOff"]
	if !ok {
		return fmt.Errorf("no sign-off was published in this scenario")
	}
	return w.equipment.publishRaw(raw)
}

func (w *world) theReleasedTaskHasReason(orderRef, reason string) error {
	taskId, ok := w.tasksByOrder[orderRef]
	if !ok {
		return fmt.Errorf("no task recorded for order %q", orderRef)
	}
	for _, e := range w.publisher.Events() {
		if r, ok := e.(shared.TaskLeaseReleased); ok && string(r.TaskId) == taskId {
			if r.Reason != reason {
				return fmt.Errorf("TaskLeaseReleased for %s has reason %q, want %q", taskId, r.Reason, reason)
			}
			return nil
		}
	}
	return fmt.Errorf("no TaskLeaseReleased for task %s among %v", taskId, w.recordedEventNames())
}

func (w *world) releaseCounts(released, would int) error {
	if got := w.equipment.obs; got.released != released || got.wouldApply != would {
		return fmt.Errorf("the release counted %d releases and %d would-be releases, want %d and %d", got.released, got.wouldApply, released, would)
	}
	return nil
}

func (w *world) registerLeaseReleaseSteps(sc *godog.ScenarioContext) {
	sc.Step(`^equipment-management delivers that sign-off again$`, w.signOffIsDeliveredAgain)
	sc.Step(`^the released Task for order "([^"]*)" carries the reason "([^"]*)"$`, w.theReleasedTaskHasReason)
	sc.Step(`^the lease release counted (\d+) releases and (\d+) would-be releases$`, w.releaseCounts)
}
