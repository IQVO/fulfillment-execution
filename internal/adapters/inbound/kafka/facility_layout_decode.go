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
)

// FacilityLayoutTopic is facility-layout's integration topic (its AsyncAPI,
// channel warehouse.facility.events). Key and subject = the aggregate the
// event is about (the aisle id, the location code).
const FacilityLayoutTopic = "warehouse.facility.events"

// The FULL CloudEvents types the facility-layout consumer applies
// (facility-layout's Published Language, pinned byte for byte in
// testdata/facility-layout.asyncapi.yaml). The consumer dispatches on these
// exact strings; every other type on the topic (the rest of the whole
// Published Language, anything added later) is ignored and committed past.
const (
	TypeAisleAccessProfileDeclared       = "com.warehouse.wms.facility-layout.aisle.AisleAccessProfileDeclared"
	TypeLocationSlotRegistered           = "com.warehouse.wms.facility-layout.locationslot.LocationSlotRegistered"
	TypeLocationSlotHandlingUnitDeclared = "com.warehouse.wms.facility-layout.locationslot.LocationSlotHandlingUnitDeclared"
	TypeLocationSlotDecommissioned       = "com.warehouse.wms.facility-layout.locationslot.LocationSlotDecommissioned"
)

// maxLevelAccessEntries is the producer's bound on levelAccess
// (maxProperties in the pinned spec).
const maxLevelAccessEntries = 64

// ErrInvalidFacilityLayout marks a valid CloudEvent of one of the four types
// whose payload breaks the pinned contract (a missing identity or instant, a
// malformed class or unit token, a malformed level key, more than 64 levels,
// undecodable data). It is deterministic: the consumer WARN-logs it and
// commits past, never retries.
var ErrInvalidFacilityLayout = errors.New("kafka: invalid facility-layout payload")

var (
	// classToken is a class or unit value: an uppercase letter followed by
	// uppercase letters, digits or underscores. The enums of the pinned spec
	// (FLOOR, STEP, LIFT_LOW, LIFT_HIGH, VNA; EACH, CASE, PALLET) all match; a
	// value added later is applied rather than dropped, and the derivation
	// (ADR 0072) decides what an unknown one means.
	classToken = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
	// levelKey is the exact text of the level segment of a location code.
	levelKey = regexp.MustCompile(`^[A-Z0-9]+$`)
)

// aisleAccessProfileDeclaredData is the payload of AisleAccessProfileDeclared,
// a FULL-STATE replacement of one aisle's profile. Both optional fields are
// omitted when absent; null and empty are tolerated as absent.
type aisleAccessProfileDeclaredData struct {
	AisleId     string         `json:"aisleId"`
	SiteCode    string         `json:"siteCode"`
	AccessClass string         `json:"accessClass"`
	LevelAccess map[string]any `json:"levelAccess"`
	DeclaredAt  time.Time      `json:"declaredAt"`
}

// slotEventData is the part of the three slot events this context reads.
// declaredAt is carried by LocationSlotHandlingUnitDeclared only; the other
// two use occurredAt.
type slotEventData struct {
	LocationCode string    `json:"locationCode"`
	HandlingUnit string    `json:"handlingUnit"`
	OccurredAt   time.Time `json:"occurredAt"`
	DeclaredAt   time.Time `json:"declaredAt"`
}

// decodeFacilityLayout decodes raw as a CloudEvents 1.0 event of one of the
// four applied types. ok=false (nil error) for a valid event of any other
// type, and for a LocationSlotRegistered that carries no handling unit
// (nothing to copy). Errors wrap cloudevents.ErrNotCloudEvent or
// ErrInvalidFacilityLayout.
func decodeFacilityLayout(raw []byte) (usecases.FacilityLayoutRequest, bool, error) {
	e, err := cloudevents.Decode(raw)
	if err != nil {
		return usecases.FacilityLayoutRequest{}, false, fmt.Errorf("kafka: %w", err)
	}
	var req usecases.FacilityLayoutRequest
	switch e.Type() {
	case TypeAisleAccessProfileDeclared:
		var data aisleAccessProfileDeclaredData
		if err := e.DataAs(&data); err != nil {
			return req, false, invalidLayout(e.ID(), "undecodable data: %v", err)
		}
		rec, err := aisleRecord(data)
		if err != nil {
			return req, false, invalidLayout(e.ID(), "%v", err)
		}
		return usecases.FacilityLayoutRequest{EventId: e.ID(), Change: usecases.AisleAccessDeclared, Aisle: rec}, true, nil
	case TypeLocationSlotHandlingUnitDeclared, TypeLocationSlotRegistered, TypeLocationSlotDecommissioned:
		var data slotEventData
		if err := e.DataAs(&data); err != nil {
			return req, false, invalidLayout(e.ID(), "undecodable data: %v", err)
		}
		req, ok, err := slotRequest(e.Type(), data)
		if err != nil {
			return usecases.FacilityLayoutRequest{}, false, invalidLayout(e.ID(), "%v", err)
		}
		req.EventId = e.ID()
		return req, ok, nil
	}
	return req, false, nil
}

func invalidLayout(eventId, format string, args ...any) error {
	return fmt.Errorf("%w: event %s: %s", ErrInvalidFacilityLayout, eventId, fmt.Sprintf(format, args...))
}

// aisleRecord validates one AisleAccessProfileDeclared payload.
func aisleRecord(d aisleAccessProfileDeclaredData) (ports.AisleAccessRecord, error) {
	if strings.TrimSpace(d.AisleId) == "" || strings.TrimSpace(d.SiteCode) == "" {
		return ports.AisleAccessRecord{}, errors.New("aisleId and siteCode are required")
	}
	if d.DeclaredAt.IsZero() {
		return ports.AisleAccessRecord{}, errors.New("declaredAt is required")
	}
	if d.AccessClass != "" && !classToken.MatchString(d.AccessClass) {
		return ports.AisleAccessRecord{}, fmt.Errorf("accessClass %q is not a class token", d.AccessClass)
	}
	levels, err := levelAccess(d.LevelAccess)
	if err != nil {
		return ports.AisleAccessRecord{}, err
	}
	return ports.AisleAccessRecord{AisleId: d.AisleId, SiteCode: d.SiteCode, AccessClass: d.AccessClass, LevelAccess: levels, DeclaredAt: d.DeclaredAt}, nil
}

// levelAccess validates the per-level map: at most 64 entries, each key the
// exact text of a level segment and each value a class token. An empty or
// null map is no levels.
func levelAccess(raw map[string]any) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(raw) > maxLevelAccessEntries {
		return nil, fmt.Errorf("levelAccess has %d entries, more than %d", len(raw), maxLevelAccessEntries)
	}
	levels := make(map[string]string, len(raw))
	for key, v := range raw {
		class, ok := v.(string)
		if !levelKey.MatchString(key) || !ok || !classToken.MatchString(class) {
			return nil, fmt.Errorf("levelAccess entry %q: %v is not a level key and a class token", key, v)
		}
		levels[key] = class
	}
	return levels, nil
}

// slotRequest validates one of the three slot payloads. A LocationSlotRegistered
// without a handling unit is ok=false.
func slotRequest(typ string, d slotEventData) (usecases.FacilityLayoutRequest, bool, error) {
	if strings.TrimSpace(d.LocationCode) == "" {
		return usecases.FacilityLayoutRequest{}, false, errors.New("locationCode is required")
	}
	switch typ {
	case TypeLocationSlotDecommissioned:
		if d.OccurredAt.IsZero() {
			return usecases.FacilityLayoutRequest{}, false, errors.New("occurredAt is required")
		}
		return slotChange(usecases.SlotRemoved, d.LocationCode, "", d.OccurredAt), true, nil
	case TypeLocationSlotRegistered:
		if d.HandlingUnit == "" {
			return usecases.FacilityLayoutRequest{}, false, nil
		}
		if d.OccurredAt.IsZero() {
			return usecases.FacilityLayoutRequest{}, false, errors.New("occurredAt is required")
		}
		return unitChange(d.LocationCode, d.HandlingUnit, d.OccurredAt)
	default:
		if d.DeclaredAt.IsZero() {
			return usecases.FacilityLayoutRequest{}, false, errors.New("declaredAt is required")
		}
		return unitChange(d.LocationCode, d.HandlingUnit, d.DeclaredAt)
	}
}

func unitChange(code, unit string, at time.Time) (usecases.FacilityLayoutRequest, bool, error) {
	if !classToken.MatchString(unit) {
		return usecases.FacilityLayoutRequest{}, false, fmt.Errorf("handlingUnit %q is not a unit token", unit)
	}
	return slotChange(usecases.SlotHandlingUnitSet, code, unit, at), true, nil
}

func slotChange(change usecases.FacilityLayoutChange, code, unit string, at time.Time) usecases.FacilityLayoutRequest {
	return usecases.FacilityLayoutRequest{Change: change, Slot: ports.SlotHandlingUnitRecord{LocationCode: code, HandlingUnit: unit, At: at}}
}

// facilityLayoutSpec is how the consumer decodes and applies its topic.
func facilityLayoutSpec(apply *usecases.ApplyFacilityLayoutEvent) copySpec[usecases.FacilityLayoutRequest] {
	return copySpec[usecases.FacilityLayoutRequest]{
		decode: decodeFacilityLayout, apply: apply.Execute, idOf: func(r usecases.FacilityLayoutRequest) string { return r.EventId },
		invalid: ErrInvalidFacilityLayout, invalidWarn: "skipping a facility-layout event with an invalid payload",
		what: "facility-layout event", failure: "applying a facility-layout event failed; retrying the same message",
	}
}
