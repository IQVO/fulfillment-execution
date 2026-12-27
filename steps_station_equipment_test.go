package main_test

// Step definitions for the station equipment read (ADR 0078): the read goes
// through the real router over the same in-memory copy the real equipment
// consumer fills and the claim reads.

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/cucumber/godog"
)

// equipmentAnswer is the REST answer of GET /stations/{stationId}/equipment.
type equipmentAnswer struct {
	StationId  string  `json:"stationId"`
	OccupantId *string `json:"occupantId"`
	Policy     string  `json:"policy"`
	Registered []struct {
		SessionId string `json:"sessionId"`
		UnitId    string `json:"unitId"`
		StartedAt string `json:"startedAt"`
	} `json:"registered"`
	Granted []struct {
		SessionId    string   `json:"sessionId"`
		UnitId       string   `json:"unitId"`
		Capabilities []string `json:"capabilities"`
	} `json:"granted"`
	Effective []string `json:"effective"`
}

func (w *world) theEquipmentOfStationIsRead(stationId string) error {
	return w.do("GET", "/stations/"+stationId+"/equipment", nil)
}

func (w *world) equipmentAnswer() (*equipmentAnswer, error) {
	var a equipmentAnswer
	if err := w.decodeLast(&a); err != nil {
		return nil, err
	}
	if a.Registered == nil || a.Granted == nil || a.Effective == nil {
		return nil, fmt.Errorf("every list must be present and never null: %s", w.body)
	}
	return &a, nil
}

func (w *world) equipmentAnswerNamesOccupant(occupant, policy string) error {
	a, err := w.equipmentAnswer()
	if err != nil {
		return err
	}
	if a.OccupantId == nil || *a.OccupantId != occupant || a.Policy != policy {
		return fmt.Errorf("answer = %s, want occupant %q under policy %q", w.body, occupant, policy)
	}
	return nil
}

func (w *world) equipmentAnswerNamesNoOccupant() error {
	var raw map[string]json.RawMessage
	if err := w.decodeLast(&raw); err != nil {
		return err
	}
	if _, present := raw["occupantId"]; present {
		return fmt.Errorf("occupantId must be omitted: %s", w.body)
	}
	return nil
}

func (w *world) equipmentAnswerRegisters(units string) error {
	a, err := w.equipmentAnswer()
	if err != nil {
		return err
	}
	var got []string
	for _, r := range a.Registered {
		got = append(got, r.UnitId)
	}
	if want := splitList(units); !reflect.DeepEqual(got, want) {
		return fmt.Errorf("registered units = %v, want %v", got, want)
	}
	return nil
}

func (w *world) equipmentAnswerRegistersNone() error {
	a, err := w.equipmentAnswer()
	if err != nil {
		return err
	}
	if len(a.Registered) != 0 {
		return fmt.Errorf("registered = %+v, want none", a.Registered)
	}
	return nil
}

func (w *world) equipmentAnswerGrants(caps, unit string) error {
	a, err := w.equipmentAnswer()
	if err != nil {
		return err
	}
	for _, g := range a.Granted {
		if g.UnitId == unit {
			if want := splitList(caps); !reflect.DeepEqual(g.Capabilities, want) {
				return fmt.Errorf("unit %s grants %v, want %v", unit, g.Capabilities, want)
			}
			return nil
		}
	}
	return fmt.Errorf("unit %s is not granted: %s", unit, w.body)
}

func (w *world) equipmentAnswerGrantsNothing() error {
	a, err := w.equipmentAnswer()
	if err != nil {
		return err
	}
	if len(a.Granted) != 0 {
		return fmt.Errorf("granted = %+v, want none", a.Granted)
	}
	return nil
}

func (w *world) effectiveEquipmentIs(caps string) error {
	a, err := w.equipmentAnswer()
	if err != nil {
		return err
	}
	if want := splitList(caps); !reflect.DeepEqual(a.Effective, want) {
		return fmt.Errorf("effective = %v, want %v", a.Effective, want)
	}
	return nil
}

func (w *world) effectiveEquipmentIsEmpty() error {
	a, err := w.equipmentAnswer()
	if err != nil {
		return err
	}
	if len(a.Effective) != 0 {
		return fmt.Errorf("effective = %v, want none", a.Effective)
	}
	return nil
}

func (w *world) equipmentAnswerIsNotCacheable() error {
	if cc := w.header.Get("Cache-Control"); !strings.EqualFold(cc, "no-store") {
		return fmt.Errorf("Cache-Control = %q, want no-store", cc)
	}
	return nil
}

func (w *world) registerStationEquipmentSteps(sc *godog.ScenarioContext) {
	sc.Step(`^the equipment of Station "([^"]*)" is read$`, w.theEquipmentOfStationIsRead)
	sc.Step(`^the equipment answer names the occupant "([^"]*)" under policy "([^"]*)"$`, w.equipmentAnswerNamesOccupant)
	sc.Step(`^the equipment answer names no occupant$`, w.equipmentAnswerNamesNoOccupant)
	sc.Step(`^the equipment answer registers the units "([^"]*)"$`, w.equipmentAnswerRegisters)
	sc.Step(`^the equipment answer registers no unit$`, w.equipmentAnswerRegistersNone)
	sc.Step(`^the equipment answer grants "([^"]*)" from unit "([^"]*)"$`, w.equipmentAnswerGrants)
	sc.Step(`^the equipment answer grants nothing$`, w.equipmentAnswerGrantsNothing)
	sc.Step(`^the effective equipment is "([^"]*)"$`, w.effectiveEquipmentIs)
	sc.Step(`^the effective equipment is empty$`, w.effectiveEquipmentIsEmpty)
	sc.Step(`^the equipment answer is not cacheable$`, w.equipmentAnswerIsNotCacheable)
}
