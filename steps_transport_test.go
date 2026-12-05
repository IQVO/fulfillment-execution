package main_test

// Plan WCS-05b task 8: the transport-edge steps. The collaborators are the
// production use cases over the in-memory doubles (task repo, command outbox,
// the recording EquipmentCommandPort); the mode step swaps them into the
// handlers reset() built, exactly as cmd/execution's buildTransport wires
// them for MATERIAL_FLOW_CONTROL_MODE=http. Mode "off" builds the very same
// use cases with the off config, so the scenarios prove the gate inside them.
// Facts and assertions on the outbox live in steps_transport_facts_test.go.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/cucumber/godog"

	kafkain "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// transportState is the per-scenario state of the transport steps.
type transportState struct {
	commands *memory.TransportCommands
	mfc      *memory.EquipmentCommands
	dispatch *usecases.DispatchTransport
	apply    *usecases.ApplyTransportFact
	logger   *slog.Logger
	dlq      *recordingSink
	logs     *bytes.Buffer
	taskID   string // the task the scenario released last ({task})
	factSeq  int
	// poisonNext makes the next released task's row undispatchable.
	poisonNext bool
}

// poisonTasks fails every read of one task, as a corrupt row would.
type poisonTasks struct {
	ports.TaskRepo
	poison shared.TaskId
}

func (p poisonTasks) FindById(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	if id == p.poison {
		return nil, errors.New("poison row: cannot rehydrate")
	}
	return p.TaskRepo.FindById(ctx, id)
}

func (w *world) materialFlowModeIs(mode string) error {
	cfg := usecases.TransportConfig{Mode: usecases.TransportMode(mode), Retry: usecases.DefaultTransportRetryConfig()}
	if err := cfg.Validate(); err != nil {
		return err
	}
	ts := &transportState{commands: memory.NewTransportCommands(), mfc: memory.NewEquipmentCommands(), dlq: &recordingSink{}, logs: &bytes.Buffer{}}
	logger := slog.New(slog.NewTextHandler(ts.logs, nil))
	create, clock, publisher := w.handlers.CreateTask, w.handlers.CreateTask.Clock, w.handlers.CreateTask.Publisher
	request := &usecases.RequestTransport{Commands: ts.commands, Config: cfg}
	create.Transport = request
	w.handlers.CompleteTask.Transport = request
	ts.dispatch = &usecases.DispatchTransport{Tasks: create.Tasks, Commands: ts.commands, Equipment: ts.mfc, Publisher: publisher, Clock: clock, Config: cfg, Logger: logger}
	apply := &usecases.ApplyTransportFact{Tasks: create.Tasks, Processed: memory.NewProcessedEventsRepo(), Commands: ts.commands,
		Publisher: publisher, Clock: clock, Config: cfg, Logger: logger}
	ts.apply, ts.logger = apply, logger
	w.transport = ts
	return nil
}

func (w *world) transportReady() (*transportState, error) {
	if w.transport == nil {
		return nil, errors.New("the material-flow-control mode step has not run")
	}
	return w.transport, nil
}

// subst replaces {task} with the id of the task the scenario released.
func (ts *transportState) subst(s string) string { return strings.ReplaceAll(s, "{task}", ts.taskID) }

func (w *world) mfcRefusesNext(n int, reason string) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	for range n {
		ts.mfc.Script(ports.TransportAnswer{}, ports.TransportRefusedOutcomeError{Reason: reason})
	}
	return nil
}

func (w *world) mfcRefusesNextOne(reason string) error { return w.mfcRefusesNext(1, reason) }

func (w *world) nextRowCannotBeDispatched() error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	ts.poisonNext = true
	return nil
}

// afterRelease records the new task and, for the poison scenario, breaks its reads.
func (w *world) afterRelease(ts *transportState, t *task.Task, err error) error {
	if err != nil {
		return fmt.Errorf("release the task: %w", err)
	}
	ts.taskID = string(t.Id())
	w.tasksByOrder[string(t.OrderRef())] = ts.taskID
	if ts.poisonNext {
		ts.dispatch.Tasks = poisonTasks{TaskRepo: ts.dispatch.Tasks, poison: t.Id()}
		ts.poisonNext = false
	}
	return nil
}

func (w *world) releaseReplenish(order, from, dest, container, due string, withDest bool) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	minutes := 60
	if due != "" {
		if _, err := fmt.Sscan(due, &minutes); err != nil {
			return err
		}
	}
	move, err := task.NewReplenishmentMove("req-"+order, "SKU-1", from, "WH1-FWD-A01-01", 24, "NORMAL")
	if err != nil {
		return err
	}
	in := usecases.TransportInput{ContainerID: container}
	if withDest {
		in.Destination = dest
	}
	cpt := shared.NewCPT(w.clock.Now().Add(time.Duration(minutes) * time.Minute))
	t, err := w.handlers.CreateTask.ExecuteReplenishmentFor(context.Background(), cpt, shared.OrderRef(order),
		shared.NewCapabilitySet("replenish"), move, in)
	return w.afterRelease(ts, t, err)
}

func (w *world) aReplenishIsReleased(order, from, dest, container string) error {
	return w.releaseReplenish(order, from, dest, container, "", true)
}

func (w *world) aReplenishIsReleasedDue(order, from, dest, container, due string) error {
	return w.releaseReplenish(order, from, dest, container, due, true)
}

func (w *world) aReplenishIsReleasedWithoutDestination(order, from, container string) error {
	return w.releaseReplenish(order, from, "", container, "", false)
}

func (w *world) aGoodsToPersonPickIsReleased(order, from, container, station string) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	plan, err := task.NewPickPlan("SKU-1", 1, "EACH", "WH1", from)
	if err != nil {
		return err
	}
	cpt := shared.NewCPT(w.clock.Now().Add(time.Hour))
	t, err := w.handlers.CreateTask.ExecuteReleaseWithPickAtSiteFor(context.Background(), task.Pick, cpt, shared.OrderRef(order),
		shared.NewCapabilitySet("pick"), false, false, "", 0, nil, &plan, "", usecases.TransportInput{ContainerID: container, Station: station})
	return w.afterRelease(ts, t, err)
}

// theDispatcherRuns drains every row due now, like the dispatcher goroutine
// does on its poll. An error (a poison row) is logged by the use case and
// ends the drain; the next run retries.
// thePickStationIs configures the station a released PICK carrying a
// container id is sent to (MATERIAL_FLOW_CONTROL_PICK_STATION).
func (w *world) thePickStationIs(station string) error {
	w.w2.workConsumer.Apply.PickStation = station
	return nil
}

func (w *world) theDispatcherRuns() error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	for range 20 {
		if n, _ := ts.dispatch.RunOnce(context.Background()); n == 0 {
			return nil
		}
	}
	return errors.New("the dispatcher did not go idle in 20 passes")
}

func (w *world) noConsumerIsBuilt() error {
	c, err := kafkain.NewMaterialFlowConsumer(usecases.TransportModeOff, []string{"127.0.0.1:1"}, kafkain.MaterialFlowControlTopic, "g", nil, nil, nil)
	if err != nil {
		return fmt.Errorf("mode off must build no consumer and no error: %w", err)
	}
	if c != nil {
		return errors.New("mode off must build no consumer")
	}
	return nil
}

func (w *world) registerTransportSteps(sc *godog.ScenarioContext) {
	sc.Step(`^the material-flow-control mode is "([^"]*)"$`, w.materialFlowModeIs)
	sc.Step(`^material-flow-control refuses the next (\d+) requests as "([^"]*)"$`, w.mfcRefusesNext)
	sc.Step(`^material-flow-control refuses the next request as "([^"]*)"$`, w.mfcRefusesNextOne)
	sc.Step(`^the transport command row of the next task cannot be dispatched$`, w.nextRowCannotBeDispatched)
	sc.Step(`^a REPLENISH task for "([^"]*)" is released from bin "([^"]*)" to destination "([^"]*)" for container "([^"]*)"$`, w.aReplenishIsReleased)
	sc.Step(`^a REPLENISH task for "([^"]*)" is released from bin "([^"]*)" to destination "([^"]*)" for container "([^"]*)" due in (\d+) minutes$`, w.aReplenishIsReleasedDue)
	sc.Step(`^a REPLENISH task for "([^"]*)" is released from bin "([^"]*)" with no destination for container "([^"]*)"$`, w.aReplenishIsReleasedWithoutDestination)
	sc.Step(`^a goods-to-person PICK task for "([^"]*)" is released from bin "([^"]*)" for container "([^"]*)" to station "([^"]*)"$`, w.aGoodsToPersonPickIsReleased)
	sc.Step(`^the goods-to-person pick station is "([^"]*)"$`, w.thePickStationIs)
	sc.Step(`^the transport dispatcher runs$`, w.theDispatcherRuns)
	sc.Step(`^no material-flow-control consumer is built$`, w.noConsumerIsBuilt)
	w.registerTransportFactSteps(sc)
	w.registerTransportAssertSteps(sc)
}
