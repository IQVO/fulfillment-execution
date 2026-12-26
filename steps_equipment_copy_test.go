package main_test

// Step definitions for the equipment copy (ADR 0074): the scenario world gets
// the real consumer over the in-memory copy, so every event goes through the
// real CloudEvents decoder and ApplyEquipmentEvent, and the claim reads the
// copy through ports.EquipmentGrants exactly as the composition root wires it.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/cucumber/godog"
	kafkago "github.com/segmentio/kafka-go"

	inboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// equipmentFeed is the producer's side of a scenario: it numbers the CloudEvents
// and the unit versions the way equipment-management does (the events of one
// command share their version).
type equipmentFeed struct {
	store    *equipmentcopy.MemoryStore
	consumer *inboundkafka.EquipmentConsumer
	versions map[string]int
	events   int
	// release is the lease release the real apply carries (ADR 0075), over the
	// world's own repositories; its policy follows the scenario's mode.
	release *usecases.ReleaseLeasesWithoutEquipment
	obs     *releaseCounter
	// last keeps the raw message of the latest event of each CloudEvents name,
	// so a step can deliver it again.
	last map[string][]byte
}

// releaseCounter counts what the release did, like the production counters do.
type releaseCounter struct{ released, wouldApply int }

func (c *releaseCounter) LeaseReleased(context.Context, task.Type, string)     { c.released++ }
func (c *releaseCounter) ReleaseWouldApply(context.Context, task.Type, string) { c.wouldApply++ }

func (w *world) equipmentCopyIsFed() error {
	store := equipmentcopy.NewMemoryStore()
	obs := &releaseCounter{}
	release := &usecases.ReleaseLeasesWithoutEquipment{
		Tasks: w.handlers.ClaimNext.Tasks, Stations: w.handlers.ClaimNext.Stations, Sessions: store, Grants: store,
		Publisher: w.publisher, Clock: w.clock, Observer: obs, // policy off until a step sets the mode
	}
	if w.handlers.FormWorkBatch != nil {
		release.Batches = w.handlers.FormWorkBatch.Batches
	}
	apply := &usecases.ApplyEquipmentEvent{Processed: memory.NewProcessedEventsRepo(), Copy: store, Release: release}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	w.equipment = &equipmentFeed{
		store:    store,
		consumer: inboundkafka.NewEquipmentConsumerFromReader(nil, inboundkafka.EquipmentTopic, apply, logger),
		versions: map[string]int{},
		release:  release, obs: obs, last: map[string][]byte{},
	}
	return nil
}

func (f *equipmentFeed) nextVersion(unit string) int {
	f.versions[unit]++
	return f.versions[unit] + 1 // the registration is version 1
}

func (f *equipmentFeed) publish(typ, name, unit string, at time.Time, data map[string]any) error {
	f.events++
	raw, err := json.Marshal(map[string]any{
		"specversion": cloudevents.SpecVersion, "id": fmt.Sprintf("bdd-equipment-%d", f.events), "source": "/warehouse/equipment-management",
		"type": typ, "subject": unit, "time": at.Format(time.RFC3339), "datacontenttype": cloudevents.DataContentType,
		"dataschema": "urn:warehouse:equipment-management:events:" + name + ":v1", "data": data,
	})
	if err != nil {
		return err
	}
	f.last[name] = raw
	return f.publishRaw(raw)
}

func (f *equipmentFeed) publishRaw(raw []byte) error {
	return f.consumer.Handle(context.Background(), kafkago.Message{Topic: inboundkafka.EquipmentTopic, Value: raw})
}

func unitData(unit, status string, version int) map[string]any {
	return map[string]any{"unit_id": unit, "site": "WH1", "unit_code": unit, "type_code": "reach-truck", "status": status, "previous_status": "AVAILABLE", "version": version}
}

func (w *world) equipmentPublishesSignOn(worker, unit, stationId, session, capabilities string) error {
	f := w.equipment
	version, at := f.nextVersion(unit), w.clock.Now().Add(-time.Minute)
	caps := make([]any, 0)
	for _, c := range splitList(capabilities) {
		caps = append(caps, c)
	}
	err := f.publish(inboundkafka.TypeEquipmentSignedOn, "EquipmentSignedOn", unit, at, map[string]any{
		"session_id": session, "unit_id": unit, "site": "WH1", "unit_code": unit, "type_code": "reach-truck",
		"associate_id": worker, "station_id": stationId, "capabilities": caps, "started_at": at.Format(time.RFC3339),
		"licence_checked": false, "inspection_checked": false, "unit_status": "IN_USE", "version": version,
	})
	if err != nil {
		return err
	}
	return f.publish(inboundkafka.TypeEquipmentAvailabilityChanged, "EquipmentAvailabilityChanged", unit, at, unitData(unit, "IN_USE", version))
}

func (w *world) equipmentPublishesSignOff(worker, session, unit, stationId string) error {
	f := w.equipment
	version, at := f.nextVersion(unit), w.clock.Now()
	err := f.publish(inboundkafka.TypeEquipmentSignedOff, "EquipmentSignedOff", unit, at, map[string]any{
		"session_id": session, "unit_id": unit, "site": "WH1", "unit_code": unit, "type_code": "reach-truck",
		"associate_id": worker, "station_id": stationId, "ended_at": at.Format(time.RFC3339), "reason_code": "OPERATOR",
		"unit_status": "AVAILABLE", "version": version,
	})
	if err != nil {
		return err
	}
	return f.publish(inboundkafka.TypeEquipmentAvailabilityChanged, "EquipmentAvailabilityChanged", unit, at, unitData(unit, "AVAILABLE", version))
}

// unitWentOutOfService is what the producer publishes when a unit in use is
// taken out of service: a sign-off for the session and the status, one version.
func (w *world) unitWentOutOfService(unit string) error {
	f := w.equipment
	return f.publish(inboundkafka.TypeEquipmentAvailabilityChanged, "EquipmentAvailabilityChanged", unit, w.clock.Now(), unitData(unit, "OUT_OF_SERVICE", f.nextVersion(unit)))
}

func (w *world) unitChangedStatus(unit, status string) error {
	f := w.equipment
	return f.publish(inboundkafka.TypeEquipmentAvailabilityChanged, "EquipmentAvailabilityChanged", unit, w.clock.Now(), unitData(unit, status, f.nextVersion(unit)))
}

func (w *world) staleInUseStatus(unit string) error {
	return w.equipment.publish(inboundkafka.TypeEquipmentAvailabilityChanged, "EquipmentAvailabilityChanged", unit, w.clock.Now().Add(-time.Hour), unitData(unit, "IN_USE", 1))
}

func (w *world) notACloudEvent() error {
	return w.equipment.publishRaw([]byte(`{"unit_id":"RT-01","status":"IN_USE","version":99}`))
}

func (w *world) registerEquipmentCopySteps(sc *godog.ScenarioContext) {
	sc.Step(`^the equipment copy is fed from equipment-management events$`, w.equipmentCopyIsFed)
	sc.Step(`^equipment-management publishes that worker "([^"]*)" signed on to unit "([^"]*)" at Station "([^"]*)" as session "([^"]*)" with capabilities "([^"]*)"$`, w.equipmentPublishesSignOn)
	sc.Step(`^equipment-management publishes that worker "([^"]*)" signed off session "([^"]*)" on unit "([^"]*)" at Station "([^"]*)"$`, w.equipmentPublishesSignOff)
	sc.Step(`^equipment-management publishes that unit "([^"]*)" went out of service$`, w.unitWentOutOfService)
	sc.Step(`^equipment-management publishes that unit "([^"]*)" changed status to "([^"]*)"$`, w.unitChangedStatus)
	sc.Step(`^equipment-management re-delivers an old in-use status of unit "([^"]*)"$`, w.staleInUseStatus)
	sc.Step(`^equipment-management publishes a message that is not a CloudEvent$`, w.notACloudEvent)
}
