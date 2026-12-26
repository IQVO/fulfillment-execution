package http_test

import (
	"encoding/json"
	stdhttp "net/http"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/claudioed/fulfillment-execution/internal/adapters/inbound/http"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

// specExample reads one named example of getStationEquipment's 200 answer.
func specExample(t *testing.T, name string) map[string]any {
	t.Helper()
	_, thisFile, _, _ := runtime.Caller(0)
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(thisFile), "..", "..", "..", "..", "apis", "openapi.yaml")) // #nosec G304 -- fixed repo-relative path, test-only
	if err != nil {
		t.Fatalf("read spec: %v", err)
	}
	var spec map[string]any
	if err := yaml.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("parse spec: %v", err)
	}
	node := any(spec)
	for _, key := range []string{"paths", "/stations/{stationId}/equipment", "get", "responses", "200", "content", "application/json", "examples", name, "value"} {
		m, ok := node.(map[string]any)
		if !ok || m[key] == nil {
			t.Fatalf("the spec has no %s", key)
		}
		node = m[key]
	}
	// Round-trip through JSON so numbers and strings compare like wire values.
	b, _ := json.Marshal(node)
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	return out
}

// The answers the spec documents are the answers the handler gives for the
// state they describe, so a client reading the examples is not misled.
func TestGetStationEquipment_TheDocumentedExamplesAreTheRealAnswers(t *testing.T) {
	const (
		unit    = "0194f3c2-7b1a-7c3e-8a5d-000000000001"
		session = "0194f3c2-7b1a-7c3e-aa5d-000000000001"
	)
	for _, tc := range []struct {
		name   string
		mode   usecases.EquipmentMode
		status string
	}{
		{"signedOn", usecases.EquipmentOn, ""},
		{"unitOutOfService", usecases.EquipmentOn, "OUT_OF_SERVICE"},
		{"policyOff", usecases.EquipmentOff, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, stations, _, clock := newTestHandlers()
			store := equipmentcopy.NewMemoryStore()
			h.GetStationEquipment = &usecases.GetStationEquipment{Stations: stations, Clock: clock,
				Equipment: usecases.EquipmentClaims{Policy: usecases.EquipmentPolicy{Mode: tc.mode}, Grants: store, Sessions: store}}
			st := station.New("station-lift-1", shared.NewCapabilitySet("pick"))
			_ = st.CheckIn("worker-42")
			_ = stations.Save(t.Context(), st)
			_, _ = store.StartSession(t.Context(), ports.EquipmentSessionStart{SessionId: session, UnitId: unit,
				StationId: "station-lift-1", AssociateId: "worker-42", StartedAt: clock.Now().Add(-10 * time.Minute),
				Capabilities: shared.NewCapabilitySet("access:LIFT_HIGH", "equip:reach-truck", "hu:pallet")})
			if tc.status != "" {
				_, _ = store.RecordUnitStatus(t.Context(), ports.EquipmentUnitStatus{UnitId: unit, Site: "WH1", Status: tc.status, Version: 2, At: clock.Now()})
			}
			rec := doJSON(t, http.NewRouter(h, nil), stdhttp.MethodGet, "/stations/station-lift-1/equipment", nil)
			var got map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatalf("decode: %v: %s", err, rec.Body.String())
			}
			if want := specExample(t, tc.name); !reflect.DeepEqual(got, want) {
				t.Fatalf("answer = %v\nspec example = %v", got, want)
			}
		})
	}
}
