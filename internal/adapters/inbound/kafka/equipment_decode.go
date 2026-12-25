package kafka

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// EquipmentTopic is equipment-management's integration topic (its AsyncAPI,
// channel warehouse.equipment-management.events). Key and subject = the unit
// id for every unit, session and inspection event.
const EquipmentTopic = "warehouse.equipment-management.events"

// The FULL CloudEvents types the equipment consumer applies (equipment-
// management's published language, pinned byte for byte in
// testdata/equipment-management.asyncapi.yaml). The consumer dispatches on
// these exact strings; every other type on the topic (the type, registration
// and inspection events, anything added later) is ignored and committed past.
const (
	TypeEquipmentSignedOn            = "com.warehouse.wms.equipment-management.session.EquipmentSignedOn"
	TypeEquipmentSignedOff           = "com.warehouse.wms.equipment-management.session.EquipmentSignedOff"
	TypeEquipmentAvailabilityChanged = "com.warehouse.wms.equipment-management.equipmentunit.EquipmentAvailabilityChanged"
)

// ErrInvalidEquipment marks a valid CloudEvent of one of the three types whose
// payload breaks the pinned contract (a missing id, associate, site or
// instant, a capability outside the producer's pattern, a version below 1,
// undecodable data). It is deterministic: the consumer WARN-logs it and
// commits past, never retries.
var ErrInvalidEquipment = errors.New("kafka: invalid equipment payload")

var (
	// producerCapability is equipment-management's own pattern for a
	// capability (its pinned spec): a namespace and a lower case, digit and
	// hyphen value of at most 40 characters.
	producerCapability = regexp.MustCompile(`^(access|hu|equip):[a-z0-9-]{1,40}$`)
	// statusToken is a unit status: the five documented values and any token
	// of the same shape the producer adds later (which is stored and, not
	// being usable, grants nothing).
	statusToken = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
)

// unitFacts is the part every unit-scoped event shares: the unit, its site, and
// its status and version after the command.
type unitFacts struct {
	UnitId  string `json:"unit_id"`
	Site    string `json:"site"`
	Version int64  `json:"version"`
}

type signedOnData struct {
	unitFacts
	SessionId    string    `json:"session_id"`
	AssociateId  string    `json:"associate_id"`
	StationId    string    `json:"station_id"`
	Capabilities *[]string `json:"capabilities"`
	StartedAt    time.Time `json:"started_at"`
	UnitStatus   string    `json:"unit_status"`
}

type signedOffData struct {
	unitFacts
	SessionId   string    `json:"session_id"`
	AssociateId string    `json:"associate_id"`
	StationId   string    `json:"station_id"`
	EndedAt     time.Time `json:"ended_at"`
	UnitStatus  string    `json:"unit_status"`
}

type availabilityChangedData struct {
	unitFacts
	Status string `json:"status"`
}

// decodeEquipment decodes raw as a CloudEvents 1.0 event of one of the three
// applied types. ok=false (nil error) for a valid event of any other type.
// Errors wrap cloudevents.ErrNotCloudEvent or ErrInvalidEquipment.
func decodeEquipment(raw []byte) (usecases.EquipmentRequest, bool, error) {
	e, err := cloudevents.Decode(raw)
	if err != nil {
		return usecases.EquipmentRequest{}, false, fmt.Errorf("kafka: %w", err)
	}
	var (
		req usecases.EquipmentRequest
		ok  bool
	)
	switch e.Type() {
	case TypeEquipmentSignedOn:
		var d signedOnData
		if err := e.DataAs(&d); err != nil {
			return req, false, invalidEquipment(e.ID(), "undecodable data: %v", err)
		}
		req, err = signedOnRequest(d)
		ok = true
	case TypeEquipmentSignedOff:
		var d signedOffData
		if err := e.DataAs(&d); err != nil {
			return req, false, invalidEquipment(e.ID(), "undecodable data: %v", err)
		}
		req, err = signedOffRequest(d)
		ok = true
	case TypeEquipmentAvailabilityChanged:
		var d availabilityChangedData
		if err := e.DataAs(&d); err != nil {
			return req, false, invalidEquipment(e.ID(), "undecodable data: %v", err)
		}
		req, err = availabilityRequest(d, e.Time())
		ok = true
	}
	if err != nil {
		return usecases.EquipmentRequest{}, false, invalidEquipment(e.ID(), "%v", err)
	}
	req.EventId = e.ID()
	return req, ok, nil
}

func invalidEquipment(eventId, format string, args ...any) error {
	return fmt.Errorf("%w: event %s: %s", ErrInvalidEquipment, eventId, fmt.Sprintf(format, args...))
}

func blank(s string) bool { return strings.TrimSpace(s) == "" }

// unitStatus validates what every unit-scoped event says about its unit.
func unitStatus(f unitFacts, status string, at time.Time) (ports.EquipmentUnitStatus, error) {
	switch {
	case blank(f.UnitId):
		return ports.EquipmentUnitStatus{}, errors.New("unit_id is required")
	case blank(f.Site):
		return ports.EquipmentUnitStatus{}, errors.New("site is required")
	case !statusToken.MatchString(status):
		return ports.EquipmentUnitStatus{}, fmt.Errorf("status %q is not a status token", status)
	case f.Version < 1:
		return ports.EquipmentUnitStatus{}, fmt.Errorf("version %d is below 1", f.Version)
	case at.IsZero():
		return ports.EquipmentUnitStatus{}, errors.New("an instant is required")
	}
	return ports.EquipmentUnitStatus{UnitId: f.UnitId, Site: f.Site, Status: status, Version: f.Version, At: at}, nil
}

func signedOnRequest(d signedOnData) (usecases.EquipmentRequest, error) {
	unit, err := unitStatus(d.unitFacts, d.UnitStatus, d.StartedAt)
	if err != nil {
		return usecases.EquipmentRequest{}, err
	}
	if blank(d.SessionId) || blank(d.AssociateId) {
		return usecases.EquipmentRequest{}, errors.New("session_id and associate_id are required")
	}
	if d.Capabilities == nil {
		return usecases.EquipmentRequest{}, errors.New("capabilities are required")
	}
	caps := shared.NewCapabilitySet()
	for _, raw := range *d.Capabilities {
		c, ok := ownCapability(raw)
		if !ok {
			return usecases.EquipmentRequest{}, fmt.Errorf("capability %q is not in the producer's pattern", raw)
		}
		caps[c] = struct{}{}
	}
	return usecases.EquipmentRequest{Change: usecases.EquipmentSessionStarted, Unit: unit, Start: ports.EquipmentSessionStart{
		SessionId: d.SessionId, UnitId: d.UnitId, StationId: d.StationId, AssociateId: d.AssociateId, Capabilities: caps, StartedAt: d.StartedAt,
	}}, nil
}

func signedOffRequest(d signedOffData) (usecases.EquipmentRequest, error) {
	unit, err := unitStatus(d.unitFacts, d.UnitStatus, d.EndedAt)
	if err != nil {
		return usecases.EquipmentRequest{}, err
	}
	if blank(d.SessionId) || blank(d.AssociateId) {
		return usecases.EquipmentRequest{}, errors.New("session_id and associate_id are required")
	}
	return usecases.EquipmentRequest{Change: usecases.EquipmentSessionEnded, Unit: unit, End: ports.EquipmentSessionEnd{
		SessionId: d.SessionId, UnitId: d.UnitId, StationId: d.StationId, AssociateId: d.AssociateId, EndedAt: d.EndedAt,
	}}, nil
}

// availabilityRequest takes the instant of the fact from the envelope time:
// the payload names none.
func availabilityRequest(d availabilityChangedData, at time.Time) (usecases.EquipmentRequest, error) {
	unit, err := unitStatus(d.unitFacts, d.Status, at)
	if err != nil {
		return usecases.EquipmentRequest{}, err
	}
	return usecases.EquipmentRequest{Change: usecases.EquipmentUnitStatusChanged, Unit: unit}, nil
}

// ownCapability translates one capability of the producer's vocabulary into
// this context's (ADR 0074 decision 8). hu: and equip: values are kept as
// published; an access: value is the class token facility-layout publishes and
// the derivation uses (upper case, underscores), where the producer spells it
// lower case with hyphens. ok is false for anything outside the producer's own
// pattern.
func ownCapability(raw string) (shared.Capability, bool) {
	if !producerCapability.MatchString(raw) {
		return "", false
	}
	if value, ok := strings.CutPrefix(raw, shared.CapabilityAccessPrefix); ok {
		return shared.AccessNeed(strings.ToUpper(strings.ReplaceAll(value, "-", "_"))), true
	}
	if value, ok := strings.CutPrefix(raw, shared.CapabilityHandlingPrefix); ok {
		return shared.HandlingNeed(value), true
	}
	value, _ := strings.CutPrefix(raw, shared.CapabilityEquipPrefix)
	return shared.EquipNeed(value), true
}

// equipmentSpec is how the consumer decodes and applies its topic.
func equipmentSpec(apply *usecases.ApplyEquipmentEvent) copySpec[usecases.EquipmentRequest] {
	return copySpec[usecases.EquipmentRequest]{
		decode: decodeEquipment, apply: apply.Execute, idOf: func(r usecases.EquipmentRequest) string { return r.EventId },
		invalid: ErrInvalidEquipment, invalidWarn: "skipping an equipment event with an invalid payload",
		what: "equipment event", failure: "applying an equipment event failed; retrying the same message",
	}
}
