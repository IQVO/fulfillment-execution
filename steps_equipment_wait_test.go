package main_test

// Step definitions for the equipment wait sweep (ADR 0079): the sweep is
// driven through its real route, over the world's own repositories and the
// equipment copy the real consumer fills, so the stamp, the grace and the
// published fact are the ones the use case produces.

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/cucumber/godog"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// waitCounter counts what the sweep did, like the production counters do.
type waitCounter struct{ reported, wouldReport int }

func (c *waitCounter) WaitReported(context.Context, task.Type)    { c.reported++ }
func (c *waitCounter) WaitWouldReport(context.Context, task.Type) { c.wouldReport++ }

func (w *world) equipmentWaitSweepIsWired(graceMinutes int) error {
	if w.equipment == nil {
		return fmt.Errorf("the equipment copy must be fed before the sweep is wired")
	}
	w.waits = &waitCounter{}
	w.handlers.SweepEquipmentWaits = &usecases.SweepEquipmentWaits{
		Tasks: w.handlers.ClaimNext.Tasks, Sites: w.equipment.store, Publisher: w.publisher, Clock: w.clock,
		Policy: w.handlers.ClaimNext.Equipment.Policy, Grace: time.Duration(graceMinutes) * time.Minute, Observer: w.waits,
	}
	return nil
}

func (w *world) theEquipmentWaitSweepRuns() error {
	return w.do(http.MethodPost, "/equipment-wait-sweeps", nil)
}

func (w *world) tasksWereReportedAsWaiting(expected int) error {
	var reported struct {
		Reported *int `json:"reported"`
	}
	if err := w.decodeLast(&reported); err != nil {
		return err
	}
	if reported.Reported == nil || *reported.Reported != expected {
		return fmt.Errorf("expected %d task(s) reported as waiting for equipment, got %v", expected, reported.Reported)
	}
	return nil
}

func (w *world) waitingFactOf(orderRef string) (shared.TaskWaitingForEquipment, error) {
	taskId, ok := w.tasksByOrder[orderRef]
	if !ok {
		return shared.TaskWaitingForEquipment{}, fmt.Errorf("no task recorded for order %q", orderRef)
	}
	for _, e := range w.publisher.Events() {
		if f, ok := e.(shared.TaskWaitingForEquipment); ok && string(f.TaskId) == taskId {
			return f, nil
		}
	}
	return shared.TaskWaitingForEquipment{}, fmt.Errorf("no TaskWaitingForEquipment for task %s among %v", taskId, w.recordedEventNames())
}

func (w *world) theWaitingFactNames(orderRef, missing string) error {
	f, err := w.waitingFactOf(orderRef)
	if err != nil {
		return err
	}
	want := splitList(missing)
	slices.Sort(want)
	if !slices.Equal(f.Missing, want) {
		return fmt.Errorf("TaskWaitingForEquipment for %s names %v, want %v", orderRef, f.Missing, want)
	}
	return nil
}

func (w *world) theWaitingFactIsFor(orderRef, site, taskType string) error {
	f, err := w.waitingFactOf(orderRef)
	if err != nil {
		return err
	}
	if f.SiteId != site || f.TaskType != taskType {
		return fmt.Errorf("TaskWaitingForEquipment for %s is for site %q and type %q, want %q and %q", orderRef, f.SiteId, f.TaskType, site, taskType)
	}
	return nil
}

func (w *world) theTaskIsMarkedWaiting(orderRef, not string) error {
	taskId, ok := w.tasksByOrder[orderRef]
	if !ok {
		return fmt.Errorf("no task recorded for order %q", orderRef)
	}
	tk, err := w.handlers.ClaimNext.Tasks.FindById(context.Background(), shared.TaskId(taskId))
	if err != nil {
		return fmt.Errorf("task %s: %w", taskId, err)
	}
	if tk == nil {
		return fmt.Errorf("task %s was not found", taskId)
	}
	marked := tk.EquipmentWaitSince() != nil || tk.EquipmentWaitReportedAt() != nil
	if marked == (not != "") {
		return fmt.Errorf("task for order %s: marked as waiting = %v, want %v", orderRef, marked, not == "")
	}
	return nil
}

func (w *world) theWaitSweepCounted(reported, would int) error {
	if w.waits == nil {
		return fmt.Errorf("the equipment wait sweep is not wired in this scenario")
	}
	if w.waits.reported != reported || w.waits.wouldReport != would {
		return fmt.Errorf("the sweep counted %d reports and %d would-be reports, want %d and %d", w.waits.reported, w.waits.wouldReport, reported, would)
	}
	return nil
}

func (w *world) registerEquipmentWaitSteps(sc *godog.ScenarioContext) {
	sc.Step(`^the equipment wait sweep is wired with a grace of (\d+) minutes$`, w.equipmentWaitSweepIsWired)
	sc.Step(`^the equipment wait sweep runs$`, w.theEquipmentWaitSweepRuns)
	sc.Step(`^(\d+) tasks? (?:were|was) reported as waiting for equipment$`, w.tasksWereReportedAsWaiting)
	sc.Step(`^the waiting fact for order "([^"]*)" names the missing capabilities "([^"]*)"$`, w.theWaitingFactNames)
	sc.Step(`^the waiting fact for order "([^"]*)" is for site "([^"]*)" and task type "([^"]*)"$`, w.theWaitingFactIsFor)
	sc.Step(`^the Task for order "([^"]*)" is (not )?marked as waiting for equipment$`, w.theTaskIsMarkedWaiting)
	sc.Step(`^the equipment wait sweep counted (\d+) reports and (\d+) would-be reports$`, w.theWaitSweepCounted)
}
