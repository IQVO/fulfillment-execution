package main_test

// Step definitions for the equipment claim rule (ADR 0072): they wire the
// policy and an in-memory grants fake onto the scenario's claim use cases,
// seed tasks that carry a site (a task made through POST /tasks has none,
// so it is never subject to the policy), and drive everything else through
// the REST boundary.

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
	"github.com/cucumber/godog"
)

func (w *world) equipmentRequirementsAre(mode string) error {
	if w.equipGrants == nil {
		w.equipGrants = memory.NewEquipmentGrants()
	}
	var grants ports.EquipmentGrants = w.equipGrants
	if w.equipment != nil {
		grants = w.equipment.store // the copy fed by equipment-management events
	}
	eq := usecases.EquipmentClaims{Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentMode(mode)}, Grants: grants}
	w.handlers.ClaimNext.Equipment = eq
	// The station equipment read (ADR 0078) runs the same rule over the same copy.
	readEq := eq
	if w.equipment != nil {
		readEq.Sessions = w.equipment.store
	}
	w.handlers.GetStationEquipment.Equipment = readEq
	if w.equipment != nil {
		w.equipment.release.Policy = eq.Policy // the lease release follows the same mode
	}
	if w.handlers.SweepEquipmentWaits != nil {
		w.handlers.SweepEquipmentWaits.Policy = eq.Policy // and so does the equipment wait sweep
	}
	if w.handlers.FormWorkBatch != nil {
		w.handlers.FormWorkBatch.Equipment = eq
	}
	return nil
}

// aTaskAtSite seeds a Pending task with a pick plan at the site, directly in
// the repository the claim reads.
func (w *world) aTaskAtSite(taskType, orderRef, site string, cptMinutes int, capabilities string) error {
	if taskType != "PICK" {
		return fmt.Errorf("only PICK tasks are seeded at a site, got %q", taskType)
	}
	plan, err := task.NewPickPlan("SKU-1", 1, "EACH", site, site+"-A-01-01-01-06-01")
	if err != nil {
		return err
	}
	caps := make([]shared.Capability, 0)
	for _, c := range splitList(capabilities) {
		caps = append(caps, shared.Capability(c))
	}
	id := shared.TaskId("site-" + orderRef)
	tk := task.New(id, task.Pick, shared.NewCPT(w.clock.Now().Add(time.Duration(cptMinutes)*time.Minute)), shared.OrderRef(orderRef),
		shared.NewCapabilitySet(caps...), false, false).WithPickPlan(&plan, 0)
	if err := w.handlers.ClaimNext.Tasks.Save(context.Background(), tk); err != nil {
		return err
	}
	w.tasksByOrder[orderRef] = string(id)
	return nil
}

func (w *world) workerSignsOn(worker, grants, stationId string) error {
	if w.equipGrants == nil {
		w.equipGrants = memory.NewEquipmentGrants()
	}
	caps := make([]shared.Capability, 0)
	for _, c := range splitList(grants) {
		caps = append(caps, shared.Capability(c))
	}
	w.equipGrants.SignOn(shared.StationId(stationId), station.OccupantId(worker), w.clock.Now().Add(-time.Minute), caps...)
	return nil
}

func (w *world) theProblemDetailNames(need string) error {
	var body struct {
		Detail string `json:"detail"`
	}
	if err := json.Unmarshal(w.body, &body); err != nil {
		return err
	}
	if !strings.Contains(body.Detail, need) {
		return fmt.Errorf("problem detail %q does not name %q", body.Detail, need)
	}
	return nil
}

func (w *world) registerClaimEquipmentSteps(sc *godog.ScenarioContext) {
	sc.Step(`^equipment requirements are "(off|shadow|on)"$`, w.equipmentRequirementsAre)
	sc.Step(`^an? "([^"]*)" Task for order "([^"]*)" at site "([^"]*)" with a CPT (\d+) minutes from now requiring capabilities "([^"]*)"$`, w.aTaskAtSite)
	sc.Step(`^worker "([^"]*)" signs on to a unit granting "([^"]*)" at Station "([^"]*)"$`, w.workerSignsOn)
	w.registerEquipmentCopySteps(sc)
	w.registerStationEquipmentSteps(sc)
	w.registerLeaseReleaseSteps(sc)
	w.registerEquipmentWaitSteps(sc)
	sc.Step(`^the problem detail names "([^"]*)"$`, w.theProblemDetailNames)
}
