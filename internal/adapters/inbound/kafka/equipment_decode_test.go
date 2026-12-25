package kafka

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

var equipAt = time.Date(2026, 12, 23, 10, 0, 7, 0, time.UTC)

// equipCE builds a raw CloudEvents 1.0 structured-mode message of the given
// type, mirroring equipment-management's pinned envelope.
func equipCE(t testing.TB, id, typ string, data map[string]any) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"specversion": "1.0", "id": id, "source": "/warehouse/equipment-management", "type": typ,
		"subject": "unit-1", "time": equipAt.Format(time.RFC3339), "datacontenttype": "application/json",
		"dataschema": "urn:warehouse:equipment-management:events:X:v1", "data": data,
	})
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	return raw
}

func signOnData() map[string]any {
	return map[string]any{
		"session_id": "sess-1", "unit_id": "unit-1", "site": "WH1", "unit_code": "RT-01", "type_code": "reach-truck",
		"associate_id": "A-100", "station_id": "S-12",
		"capabilities": []any{"access:lift-high", "equip:reach-truck", "hu:pallet"},
		"limits":       map[string]any{"positions": 2, "max_load_kg": 1600},
		"started_at":   equipAt.Format(time.RFC3339), "licence_checked": false, "inspection_checked": false,
		"unit_status": "IN_USE", "version": 3,
	}
}

func signOffData() map[string]any {
	return map[string]any{
		"session_id": "sess-1", "unit_id": "unit-1", "site": "WH1", "unit_code": "RT-01", "type_code": "reach-truck",
		"associate_id": "A-100", "station_id": "S-12", "ended_at": equipAt.Add(time.Hour).Format(time.RFC3339),
		"reason_code": "OPERATOR", "unit_status": "AVAILABLE", "version": 4,
	}
}

func availabilityData() map[string]any {
	return map[string]any{
		"unit_id": "unit-1", "site": "WH1", "unit_code": "RT-01", "type_code": "reach-truck",
		"status": "OUT_OF_SERVICE", "previous_status": "IN_USE", "reason_code": "DEFECT_REPORTED", "version": 6,
	}
}

func TestDecodeEquipment_SignedOn(t *testing.T) {
	req, ok, err := decodeEquipment(equipCE(t, "ce-1", TypeEquipmentSignedOn, signOnData()))
	if err != nil || !ok {
		t.Fatalf("decode = (ok=%v, err=%v), want ok", ok, err)
	}
	s := req.Start
	if req.EventId != "ce-1" || req.Change != usecases.EquipmentSessionStarted || !s.StartedAt.Equal(equipAt) {
		t.Fatalf("request = %+v", req)
	}
	if s.SessionId != "sess-1" || s.UnitId != "unit-1" || s.StationId != "S-12" || s.AssociateId != "A-100" {
		t.Fatalf("session = %+v", s)
	}
	assertCaps(t, s.Capabilities, "access:LIFT_HIGH", "equip:reach-truck", "hu:pallet")
	if u := req.Unit; u.UnitId != "unit-1" || u.Site != "WH1" || u.Status != "IN_USE" || u.Version != 3 || !u.At.Equal(equipAt) {
		t.Fatalf("unit = %+v", u)
	}
}

func assertCaps(t *testing.T, got shared.CapabilitySet, want ...shared.Capability) {
	t.Helper()
	w := shared.NewCapabilitySet(want...)
	if len(got) != len(w) || !got.HasAll(w) {
		t.Fatalf("capabilities = %v, want %v (this context's vocabulary)", got, w)
	}
}

func TestDecodeEquipment_SignedOnWithoutAStationOrLimits(t *testing.T) {
	d := signOnData()
	delete(d, "station_id")
	delete(d, "limits")
	req, ok, err := decodeEquipment(equipCE(t, "ce-1", TypeEquipmentSignedOn, d))
	if err != nil || !ok || req.Start.StationId != "" {
		t.Fatalf("decode = (%+v, ok=%v, err=%v); a sign-on without a station is valid and has no station", req, ok, err)
	}
}

func TestDecodeEquipment_SignedOff(t *testing.T) {
	req, ok, err := decodeEquipment(equipCE(t, "ce-2", TypeEquipmentSignedOff, signOffData()))
	if err != nil || !ok {
		t.Fatalf("decode = (ok=%v, err=%v), want ok", ok, err)
	}
	e, u := req.End, req.Unit
	if req.Change != usecases.EquipmentSessionEnded || e.SessionId != "sess-1" || e.UnitId != "unit-1" || e.StationId != "S-12" ||
		e.AssociateId != "A-100" || !e.EndedAt.Equal(equipAt.Add(time.Hour)) ||
		u.Status != "AVAILABLE" || u.Version != 4 || !u.At.Equal(equipAt.Add(time.Hour)) {
		t.Fatalf("request = %+v", req)
	}
}

func TestDecodeEquipment_AvailabilityChanged(t *testing.T) {
	req, ok, err := decodeEquipment(equipCE(t, "ce-3", TypeEquipmentAvailabilityChanged, availabilityData()))
	if err != nil || !ok {
		t.Fatalf("decode = (ok=%v, err=%v), want ok", ok, err)
	}
	u := req.Unit
	if req.Change != usecases.EquipmentUnitStatusChanged || u.UnitId != "unit-1" || u.Site != "WH1" || u.Status != "OUT_OF_SERVICE" ||
		u.Version != 6 || !u.At.Equal(equipAt) {
		t.Fatalf("request = %+v; the instant of a status is the envelope time", req)
	}
}

// Dispatch is on the FULL type: every other type, a look-alike and a .v2 type
// included, is skipped without an error.
func TestDecodeEquipment_OtherTypesAreSkipped(t *testing.T) {
	for _, typ := range []string{
		"com.warehouse.wms.equipment-management.equipmenttype.EquipmentTypeDefined",
		"com.warehouse.wms.equipment-management.equipmentunit.EquipmentUnitRegistered",
		"com.warehouse.wms.equipment-management.inspection.PreUseInspectionRecorded",
		TypeEquipmentSignedOn + ".v2",
		"EquipmentSignedOn",
		"com.warehouse.wms.equipment-management.equipmentunit.EquipmentSignedOn",
		"",
	} {
		if typ == "" {
			continue
		}
		if _, ok, err := decodeEquipment(equipCE(t, "ce", typ, signOnData())); ok || err != nil {
			t.Errorf("type %q: ok=%v err=%v, want skipped without error", typ, ok, err)
		}
	}
}

func TestDecodeEquipment_NotACloudEvent(t *testing.T) {
	for name, raw := range map[string][]byte{
		"flat": []byte(`{"unit_id":"unit-1","status":"IN_USE","version":3}`), "garbage": []byte("not json"), "empty": nil,
	} {
		if _, ok, err := decodeEquipment(raw); ok || !errors.Is(err, cloudevents.ErrNotCloudEvent) {
			t.Errorf("%s: ok=%v err=%v, want ErrNotCloudEvent", name, ok, err)
		}
	}
}

func TestDecodeEquipment_UnknownMembersAreIgnored(t *testing.T) {
	d := signOnData()
	d["futureField"] = map[string]any{"deep": []any{1, "two"}}
	if _, ok, err := decodeEquipment(equipCE(t, "ce", TypeEquipmentSignedOn, d)); !ok || err != nil {
		t.Fatalf("ok=%v err=%v; an additive member must not matter", ok, err)
	}
}

func TestDecodeEquipment_InvalidPayloads(t *testing.T) {
	type mutation struct {
		typ  string
		base func() map[string]any
		edit func(map[string]any)
	}
	del := func(k string) func(map[string]any) { return func(m map[string]any) { delete(m, k) } }
	set := func(k string, v any) func(map[string]any) { return func(m map[string]any) { m[k] = v } }
	on, off, av := TypeEquipmentSignedOn, TypeEquipmentSignedOff, TypeEquipmentAvailabilityChanged
	cases := map[string]mutation{
		"on: no session id":           {on, signOnData, del("session_id")},
		"on: blank session id":        {on, signOnData, set("session_id", "  ")},
		"on: no unit id":              {on, signOnData, del("unit_id")},
		"on: no site":                 {on, signOnData, del("site")},
		"on: no associate":            {on, signOnData, del("associate_id")},
		"on: no capabilities":         {on, signOnData, del("capabilities")},
		"on: capabilities not a list": {on, signOnData, set("capabilities", "access:lift-high")},
		"on: capability upper case":   {on, signOnData, set("capabilities", []any{"access:LIFT_HIGH"})},
		"on: capability no namespace": {on, signOnData, set("capabilities", []any{"lift-high"})},
		"on: capability unknown ns":   {on, signOnData, set("capabilities", []any{"role:picker"})},
		"on: capability empty value":  {on, signOnData, set("capabilities", []any{"hu:"})},
		"on: capability too long":     {on, signOnData, set("capabilities", []any{"hu:" + strings.Repeat("a", 41)})},
		"on: capability not a string": {on, signOnData, set("capabilities", []any{7})},
		"on: no start":                {on, signOnData, del("started_at")},
		"on: bad start":               {on, signOnData, set("started_at", "yesterday")},
		"on: no status":               {on, signOnData, del("unit_status")},
		"on: lower case status":       {on, signOnData, set("unit_status", "in_use")},
		"on: no version":              {on, signOnData, del("version")},
		"on: version zero":            {on, signOnData, set("version", 0)},
		"on: negative version":        {on, signOnData, set("version", -2)},
		"on: fractional version":      {on, signOnData, set("version", 2.5)},
		"on: version as text":         {on, signOnData, set("version", "3")},
		"off: no session id":          {off, signOffData, del("session_id")},
		"off: no unit id":             {off, signOffData, del("unit_id")},
		"off: no associate":           {off, signOffData, del("associate_id")},
		"off: no end":                 {off, signOffData, del("ended_at")},
		"off: no status":              {off, signOffData, del("unit_status")},
		"off: version zero":           {off, signOffData, set("version", 0)},
		"off: no site":                {off, signOffData, del("site")},
		"av: no unit id":              {av, availabilityData, del("unit_id")},
		"av: no site":                 {av, availabilityData, del("site")},
		"av: no status":               {av, availabilityData, del("status")},
		"av: status with a space":     {av, availabilityData, set("status", "IN USE")},
		"av: no version":              {av, availabilityData, del("version")},
		"av: version zero":            {av, availabilityData, set("version", 0)},
		"av: data not an object":      {av, func() map[string]any { return nil }, func(map[string]any) {}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			d := c.base()
			if d != nil {
				c.edit(d)
			}
			raw := equipCE(t, "ce-bad", c.typ, d)
			if d == nil {
				raw = []byte(strings.Replace(string(raw), `"data":null`, `"data":"text"`, 1))
			}
			if _, ok, err := decodeEquipment(raw); ok || !errors.Is(err, ErrInvalidEquipment) {
				t.Fatalf("ok=%v err=%v, want ErrInvalidEquipment", ok, err)
			}
		})
	}
}

// A status token the producer adds later is stored, not refused: it is not
// usable, so it grants nothing.
func TestDecodeEquipment_ANewStatusTokenIsStored(t *testing.T) {
	d := availabilityData()
	d["status"] = "IN_REPAIR"
	req, ok, err := decodeEquipment(equipCE(t, "ce", TypeEquipmentAvailabilityChanged, d))
	if err != nil || !ok || req.Unit.Status != "IN_REPAIR" {
		t.Fatalf("req=%+v ok=%v err=%v", req, ok, err)
	}
}

func TestOwnCapability_Translation(t *testing.T) {
	cases := map[string]shared.Capability{
		"access:lift-high": "access:LIFT_HIGH", "access:lift-low": "access:LIFT_LOW", "access:vna": "access:VNA",
		"access:step": "access:STEP", "access:floor": "access:FLOOR", "access:a1-b2": "access:A1_B2",
		"hu:pallet": "hu:pallet", "hu:case": "hu:case", "equip:reach-truck": "equip:reach-truck", "equip:scanner": "equip:scanner",
	}
	for in, want := range cases {
		got, ok := ownCapability(in)
		if !ok || got != want {
			t.Errorf("ownCapability(%q) = %q, %v; want %q", in, got, ok, want)
		}
	}
	for _, in := range []string{"", "access:", "access:LIFT_HIGH", "access:lift_high", "hu:Pallet", "Equip:scanner", "access: lift-high", "access:lift-high ", "x:y"} {
		if got, ok := ownCapability(in); ok {
			t.Errorf("ownCapability(%q) = %q, want refused", in, got)
		}
	}
}

// Property: every capability the producer's own pattern allows is accepted,
// keeps its namespace, and an access class round-trips through the class
// token facility-layout publishes (upper case, underscores).
func TestOwnCapability_AnyPublishedCapabilityIsAcceptedAndStaysInItsNamespace(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ns := rapid.SampledFrom([]string{"access", "hu", "equip"}).Draw(t, "namespace")
		value := rapid.StringMatching(`[a-z0-9-]{1,40}`).Draw(t, "value")
		got, ok := ownCapability(ns + ":" + value)
		if !ok {
			t.Fatalf("%s:%s was refused", ns, value)
		}
		if !got.IsEquipmentNeed() || !strings.HasPrefix(string(got), ns+":") {
			t.Fatalf("%s:%s became %q", ns, value, got)
		}
		if ns == "access" && strings.Contains(string(got), "-") {
			t.Fatalf("access class %q keeps a hyphen", got)
		}
		if ns != "access" && string(got) != ns+":"+value {
			t.Fatalf("%s:%s changed to %q, only access is translated", ns, value, got)
		}
	})
}
