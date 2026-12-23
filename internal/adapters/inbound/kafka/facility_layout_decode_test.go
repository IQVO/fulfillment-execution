package kafka

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

var layoutAt = time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)

// layoutCE builds a raw CloudEvents 1.0 structured-mode message of the given
// type, mirroring facility-layout's pinned envelope.
func layoutCE(t *testing.T, id, typ string, data map[string]any) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"specversion":     "1.0",
		"id":              id,
		"source":          "/warehouse/facility-layout",
		"type":            typ,
		"subject":         "WH1-STOR-AMB-A07",
		"time":            layoutAt.Format(time.RFC3339),
		"datacontenttype": "application/json",
		"dataschema":      "urn:warehouse:facility-layout:events:X:v1",
		"data":            data,
	})
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	return raw
}

func aisleData() map[string]any {
	return map[string]any{
		"eventName": "AisleAccessProfileDeclared", "occurredAt": layoutAt.Format(time.RFC3339),
		"aisleId": "WH1-STOR-AMB-A07", "zoneId": "WH1-STOR-AMB", "siteCode": "WH1",
		"accessClass": "LIFT_LOW", "levelAccess": map[string]any{"01": "FLOOR", "06": "LIFT_HIGH"},
		"declaredAt": layoutAt.Format(time.RFC3339),
	}
}

func slotUnitData() map[string]any {
	return map[string]any{
		"eventName": "LocationSlotHandlingUnitDeclared", "occurredAt": layoutAt.Format(time.RFC3339),
		"locationCode": "WH1-STOR-AMB-A07-03-06-B", "handlingUnit": "PALLET", "declaredAt": layoutAt.Add(time.Minute).Format(time.RFC3339),
	}
}

func slotRegisteredData() map[string]any {
	return map[string]any{
		"eventName": "LocationSlotRegistered", "occurredAt": layoutAt.Format(time.RFC3339),
		"locationCode": "WH1-STOR-AMB-A07-03-06-B", "aisleId": "WH1-STOR-AMB-A07", "zoneId": "WH1-STOR-AMB",
		"locationType": "PalletRack", "role": "Storage", "handlingUnit": "CASE",
	}
}

func TestDecodeFacilityLayout_Aisle(t *testing.T) {
	req, ok, err := decodeFacilityLayout(layoutCE(t, "ce-1", TypeAisleAccessProfileDeclared, aisleData()))
	if err != nil || !ok {
		t.Fatalf("decode = (ok=%v, err=%v), want ok", ok, err)
	}
	a := req.Aisle
	if req.EventId != "ce-1" || req.Change != usecases.AisleAccessDeclared || a.AisleId != "WH1-STOR-AMB-A07" || a.SiteCode != "WH1" ||
		a.AccessClass != "LIFT_LOW" || a.LevelAccess["01"] != "FLOOR" || a.LevelAccess["06"] != "LIFT_HIGH" || len(a.LevelAccess) != 2 ||
		!a.DeclaredAt.Equal(layoutAt) {
		t.Fatalf("request = %+v", req)
	}
}

func TestDecodeFacilityLayout_AisleClearedAndPartialProfiles(t *testing.T) {
	cases := map[string]struct {
		mutate func(map[string]any)
		class  string
		levels int
	}{
		"class only":     {func(d map[string]any) { delete(d, "levelAccess") }, "LIFT_LOW", 0},
		"levels only":    {func(d map[string]any) { delete(d, "accessClass") }, "", 2},
		"cleared":        {func(d map[string]any) { delete(d, "accessClass"); delete(d, "levelAccess") }, "", 0},
		"null fields":    {func(d map[string]any) { d["accessClass"] = nil; d["levelAccess"] = nil }, "", 0},
		"empty object":   {func(d map[string]any) { delete(d, "accessClass"); d["levelAccess"] = map[string]any{} }, "", 0},
		"empty class":    {func(d map[string]any) { d["accessClass"] = ""; delete(d, "levelAccess") }, "", 0},
		"future class":   {func(d map[string]any) { d["accessClass"] = "REACH_2"; delete(d, "levelAccess") }, "REACH_2", 0},
		"unknown member": {func(d map[string]any) { d["somethingNew"] = []any{1, "x"} }, "LIFT_LOW", 2},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			d := aisleData()
			c.mutate(d)
			req, ok, err := decodeFacilityLayout(layoutCE(t, "ce", TypeAisleAccessProfileDeclared, d))
			if err != nil || !ok {
				t.Fatalf("decode = (ok=%v, err=%v), want ok", ok, err)
			}
			if req.Aisle.AccessClass != c.class || len(req.Aisle.LevelAccess) != c.levels {
				t.Fatalf("aisle = %+v, want class %q and %d levels", req.Aisle, c.class, c.levels)
			}
			if cleared := c.class == "" && c.levels == 0; req.Aisle.Cleared() != cleared {
				t.Fatalf("Cleared() = %v, want %v", req.Aisle.Cleared(), cleared)
			}
		})
	}
}

func TestDecodeFacilityLayout_InvalidAislePayloads(t *testing.T) {
	tooMany := map[string]any{}
	for i := 0; i < 65; i++ {
		tooMany[fmt.Sprintf("L%02d", i)] = "STEP"
	}
	cases := map[string]func(map[string]any){
		"missing aisleId":      func(d map[string]any) { delete(d, "aisleId") },
		"blank aisleId":        func(d map[string]any) { d["aisleId"] = "  " },
		"missing siteCode":     func(d map[string]any) { delete(d, "siteCode") },
		"missing declaredAt":   func(d map[string]any) { delete(d, "declaredAt") },
		"bad declaredAt":       func(d map[string]any) { d["declaredAt"] = "yesterday" },
		"lower-case class":     func(d map[string]any) { d["accessClass"] = "lift_low" },
		"class with a space":   func(d map[string]any) { d["accessClass"] = "LIFT LOW" },
		"numeric class":        func(d map[string]any) { d["accessClass"] = 3 },
		"lower-case level key": func(d map[string]any) { d["levelAccess"] = map[string]any{"a": "STEP"} },
		"punctuated level key": func(d map[string]any) { d["levelAccess"] = map[string]any{"0-6": "STEP"} },
		"empty level key":      func(d map[string]any) { d["levelAccess"] = map[string]any{"": "STEP"} },
		"empty level class":    func(d map[string]any) { d["levelAccess"] = map[string]any{"06": ""} },
		"bad level class":      func(d map[string]any) { d["levelAccess"] = map[string]any{"06": "high"} },
		"numeric level class":  func(d map[string]any) { d["levelAccess"] = map[string]any{"06": 1} },
		"levels not an object": func(d map[string]any) { d["levelAccess"] = []any{"06"} },
		"65 levels":            func(d map[string]any) { d["levelAccess"] = tooMany },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			d := aisleData()
			mutate(d)
			_, _, err := decodeFacilityLayout(layoutCE(t, "ce-bad", TypeAisleAccessProfileDeclared, d))
			if !errors.Is(err, ErrInvalidFacilityLayout) {
				t.Fatalf("err = %v, want ErrInvalidFacilityLayout", err)
			}
		})
	}
	// the boundary: exactly 64 levels is valid
	d := aisleData()
	ok64 := map[string]any{}
	for i := 0; i < 64; i++ {
		ok64[fmt.Sprintf("L%02d", i)] = "STEP"
	}
	d["levelAccess"] = ok64
	if req, ok, err := decodeFacilityLayout(layoutCE(t, "ce", TypeAisleAccessProfileDeclared, d)); err != nil || !ok || len(req.Aisle.LevelAccess) != 64 {
		t.Fatalf("64 levels = (%d, ok=%v, err=%v), want accepted", len(req.Aisle.LevelAccess), ok, err)
	}
}

func TestDecodeFacilityLayout_SlotHandlingUnitDeclared(t *testing.T) {
	req, ok, err := decodeFacilityLayout(layoutCE(t, "ce-2", TypeLocationSlotHandlingUnitDeclared, slotUnitData()))
	if err != nil || !ok {
		t.Fatalf("decode = (ok=%v, err=%v), want ok", ok, err)
	}
	if req.Change != usecases.SlotHandlingUnitSet || req.Slot.LocationCode != "WH1-STOR-AMB-A07-03-06-B" || req.Slot.HandlingUnit != "PALLET" ||
		!req.Slot.At.Equal(layoutAt.Add(time.Minute)) {
		t.Fatalf("request = %+v; the instant is declaredAt", req)
	}
}

func TestDecodeFacilityLayout_SlotRegisteredCarriesTheUnitOnlyWhenPresent(t *testing.T) {
	req, ok, err := decodeFacilityLayout(layoutCE(t, "ce-3", TypeLocationSlotRegistered, slotRegisteredData()))
	if err != nil || !ok || req.Change != usecases.SlotHandlingUnitSet || req.Slot.HandlingUnit != "CASE" || !req.Slot.At.Equal(layoutAt) {
		t.Fatalf("decode = %+v, ok=%v, err=%v; want the CASE unit at occurredAt", req, ok, err)
	}
	for name, mutate := range map[string]func(map[string]any){
		"absent": func(d map[string]any) { delete(d, "handlingUnit") },
		"null":   func(d map[string]any) { d["handlingUnit"] = nil },
		"empty":  func(d map[string]any) { d["handlingUnit"] = "" },
	} {
		t.Run(name, func(t *testing.T) {
			d := slotRegisteredData()
			mutate(d)
			if _, ok, err := decodeFacilityLayout(layoutCE(t, "ce", TypeLocationSlotRegistered, d)); ok || err != nil {
				t.Fatalf("a slot registered without a unit = (ok=%v, err=%v), want ignored (nothing to copy)", ok, err)
			}
		})
	}
}

func TestDecodeFacilityLayout_SlotDecommissioned(t *testing.T) {
	d := map[string]any{"eventName": "LocationSlotDecommissioned", "occurredAt": layoutAt.Format(time.RFC3339), "locationCode": "WH1-STOR-AMB-A07-03-06-B"}
	req, ok, err := decodeFacilityLayout(layoutCE(t, "ce-4", TypeLocationSlotDecommissioned, d))
	if err != nil || !ok || req.Change != usecases.SlotRemoved || req.Slot.LocationCode != "WH1-STOR-AMB-A07-03-06-B" || !req.Slot.At.Equal(layoutAt) || req.Slot.HandlingUnit != "" {
		t.Fatalf("decode = %+v, ok=%v, err=%v", req, ok, err)
	}
}

func TestDecodeFacilityLayout_InvalidSlotPayloads(t *testing.T) {
	cases := map[string]struct {
		typ    string
		base   func() map[string]any
		mutate func(map[string]any)
	}{
		"unit: no code":       {TypeLocationSlotHandlingUnitDeclared, slotUnitData, func(d map[string]any) { delete(d, "locationCode") }},
		"unit: no unit":       {TypeLocationSlotHandlingUnitDeclared, slotUnitData, func(d map[string]any) { delete(d, "handlingUnit") }},
		"unit: lower case":    {TypeLocationSlotHandlingUnitDeclared, slotUnitData, func(d map[string]any) { d["handlingUnit"] = "pallet" }},
		"unit: numeric":       {TypeLocationSlotHandlingUnitDeclared, slotUnitData, func(d map[string]any) { d["handlingUnit"] = 4 }},
		"unit: no declaredAt": {TypeLocationSlotHandlingUnitDeclared, slotUnitData, func(d map[string]any) { delete(d, "declaredAt") }},
		"unit: bad time":      {TypeLocationSlotHandlingUnitDeclared, slotUnitData, func(d map[string]any) { d["declaredAt"] = "x" }},
		"registered: no code": {TypeLocationSlotRegistered, slotRegisteredData, func(d map[string]any) { delete(d, "locationCode") }},
		"registered: bad unit": {TypeLocationSlotRegistered, slotRegisteredData, func(d map[string]any) {
			d["handlingUnit"] = "Pallet"
		}},
		"registered: no time": {TypeLocationSlotRegistered, slotRegisteredData, func(d map[string]any) { delete(d, "occurredAt") }},
		"removed: no code": {TypeLocationSlotDecommissioned, func() map[string]any {
			return map[string]any{"occurredAt": layoutAt.Format(time.RFC3339), "locationCode": "X"}
		}, func(d map[string]any) { delete(d, "locationCode") }},
		"removed: no time": {TypeLocationSlotDecommissioned, func() map[string]any {
			return map[string]any{"occurredAt": layoutAt.Format(time.RFC3339), "locationCode": "X"}
		}, func(d map[string]any) { delete(d, "occurredAt") }},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			d := c.base()
			c.mutate(d)
			// a CloudEvent time would otherwise rescue a missing occurredAt: this
			// fixture's envelope time is present, so the decoder must NOT use it
			_, _, err := decodeFacilityLayout(layoutCE(t, "ce-bad", c.typ, d))
			if !errors.Is(err, ErrInvalidFacilityLayout) {
				t.Fatalf("err = %v, want ErrInvalidFacilityLayout", err)
			}
		})
	}
}

func TestDecodeFacilityLayout_IgnoresEveryOtherType(t *testing.T) {
	for _, typ := range []string{
		"com.warehouse.wms.facility-layout.aisle.AisleRegistered",
		"com.warehouse.wms.facility-layout.aisle.AisleGeometryUpdated",
		"com.warehouse.wms.facility-layout.locationslot.LocationSlotTakenOutOfService",
		"com.warehouse.wms.facility-layout.locationslot.LocationSlotReturnedToService",
		"com.warehouse.wms.facility-layout.site.SiteRegistered",
		"com.warehouse.wms.facility-layout.aisle.AisleAccessProfileDeclared.v2",
		strings.ToLower(TypeAisleAccessProfileDeclared),
	} {
		if _, ok, err := decodeFacilityLayout(layoutCE(t, "ce", typ, aisleData())); ok || err != nil {
			t.Errorf("%s = (ok=%v, err=%v), want ignored", typ, ok, err)
		}
	}
}

func TestDecodeFacilityLayout_NotACloudEvent(t *testing.T) {
	if _, _, err := decodeFacilityLayout([]byte(`{"aisleId":"x"}`)); !errors.Is(err, cloudevents.ErrNotCloudEvent) {
		t.Fatalf("err = %v, want ErrNotCloudEvent", err)
	}
}

func TestDecodeFacilityLayout_UndecodableDataIsInvalid(t *testing.T) {
	raw := layoutCE(t, "ce", TypeAisleAccessProfileDeclared, map[string]any{"aisleId": 7})
	if _, _, err := decodeFacilityLayout(raw); !errors.Is(err, ErrInvalidFacilityLayout) {
		t.Fatalf("err = %v, want ErrInvalidFacilityLayout", err)
	}
}
