package http_test

import (
	"context"
	"encoding/json"
	"errors"
	stdhttp "net/http"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/inbound/http"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

const stationNotFoundType = "https://errors.fulfillment-execution.warehouse-systems.dev/station-not-found"

// stationEquipmentRig is the REST read of ADR 0078 over an in-memory copy.
func stationEquipmentRig(t *testing.T, mode usecases.EquipmentMode) (stdhttp.Handler, *equipmentcopy.MemoryStore) {
	t.Helper()
	h, _, stations, _, clock := newTestHandlers()
	store := equipmentcopy.NewMemoryStore()
	h.GetStationEquipment = &usecases.GetStationEquipment{
		Stations: stations, Clock: clock,
		Equipment: usecases.EquipmentClaims{Policy: usecases.EquipmentPolicy{Mode: mode}, Grants: store, Sessions: store},
	}
	st := station.New("s1", shared.NewCapabilitySet("pick"))
	_ = st.CheckIn("worker-1")
	_ = stations.Save(t.Context(), st)
	_, err := store.StartSession(t.Context(), ports.EquipmentSessionStart{
		SessionId: "sess-1", UnitId: "RT-01", StationId: "s1", AssociateId: "worker-1",
		Capabilities: shared.NewCapabilitySet("access:LIFT_HIGH", "hu:pallet"), StartedAt: clock.Now().Add(-10 * time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	return http.NewRouter(h, nil), store
}

func TestGetStationEquipment_OnAnswersTheUnitsGrantsAndEffective(t *testing.T) {
	srv, _ := stationEquipmentRig(t, usecases.EquipmentOn)
	rec := doJSON(t, srv, stdhttp.MethodGet, "/stations/s1/equipment", nil)
	if rec.Code != stdhttp.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store on a live read", cc)
	}
	want := `{"stationId":"s1","occupantId":"worker-1","policy":"on",` +
		`"registered":[{"sessionId":"sess-1","unitId":"RT-01","startedAt":"2026-01-01T11:50:00Z"}],` +
		`"granted":[{"sessionId":"sess-1","unitId":"RT-01","capabilities":["access:LIFT_HIGH","hu:pallet"]}],` +
		`"effective":["access:LIFT_HIGH","hu:pallet"]}`
	if got := strings.TrimSpace(rec.Body.String()); got != want {
		t.Fatalf("body = %s\nwant   %s", got, want)
	}
}

// Policy off is the default: the same station answers empty lists with the
// policy named, nothing from the copy.
func TestGetStationEquipment_OffAnswersEmptyListsNotNull(t *testing.T) {
	srv, _ := stationEquipmentRig(t, usecases.EquipmentOff)
	rec := doJSON(t, srv, stdhttp.MethodGet, "/stations/s1/equipment", nil)
	want := `{"stationId":"s1","occupantId":"worker-1","policy":"off","registered":[],"granted":[],"effective":[]}`
	if rec.Code != stdhttp.StatusOK || strings.TrimSpace(rec.Body.String()) != want {
		t.Fatalf("status %d body %s, want %s", rec.Code, rec.Body.String(), want)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q", cc)
	}
}

func TestGetStationEquipment_OccupantIdIsOmittedWhenNobodyIsCheckedIn(t *testing.T) {
	h, _, stations, _, clock := newTestHandlers()
	h.GetStationEquipment = &usecases.GetStationEquipment{Stations: stations, Clock: clock,
		Equipment: usecases.EquipmentClaims{Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn}}}
	_ = stations.Save(t.Context(), station.New("s2", shared.NewCapabilitySet("pick")))
	rec := doJSON(t, http.NewRouter(h, nil), stdhttp.MethodGet, "/stations/s2/equipment", nil)
	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v: %s", err, rec.Body.String())
	}
	if _, present := body["occupantId"]; present {
		t.Fatalf("occupantId must be omitted, got %s", rec.Body.String())
	}
}

func TestGetStationEquipment_UnknownStationIsTheExisting404(t *testing.T) {
	srv, _ := stationEquipmentRig(t, usecases.EquipmentOn)
	rec := doJSON(t, srv, stdhttp.MethodGet, "/stations/nope/equipment", nil)
	assertProblemDetails(t, rec, stdhttp.StatusNotFound, stationNotFoundType, "/stations/nope/equipment")
}

func TestGetStationEquipment_AnotherOccupantSeesNoneOfTheFirstOnesUnits(t *testing.T) {
	srv, _ := stationEquipmentRig(t, usecases.EquipmentOn)
	_ = doJSON(t, srv, stdhttp.MethodPost, "/stations/s1/check-outs", nil)
	_ = doJSON(t, srv, stdhttp.MethodPost, "/stations/s1/check-ins", map[string]any{"occupantId": "worker-2"})
	rec := doJSON(t, srv, stdhttp.MethodGet, "/stations/s1/equipment", nil)
	want := `{"stationId":"s1","occupantId":"worker-2","policy":"on","registered":[],"granted":[],"effective":[]}`
	if strings.TrimSpace(rec.Body.String()) != want {
		t.Fatalf("body = %s, want %s", rec.Body.String(), want)
	}
}

func TestGetStationEquipment_AnUnreadableCopyIs500NotASmallerAnswer(t *testing.T) {
	h, _, stations, _, clock := newTestHandlers()
	h.GetStationEquipment = &usecases.GetStationEquipment{Stations: stations, Clock: clock,
		Equipment: usecases.EquipmentClaims{Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn}, Sessions: brokenSessions{}}}
	st := station.New("s1", shared.NewCapabilitySet("pick"))
	_ = st.CheckIn("worker-1")
	_ = stations.Save(t.Context(), st)
	rec := doJSON(t, http.NewRouter(h, nil), stdhttp.MethodGet, "/stations/s1/equipment", nil)
	assertProblemDetails(t, rec, stdhttp.StatusInternalServerError, "https://errors.fulfillment-execution.warehouse-systems.dev/internal-error", "/stations/s1/equipment")
}

type brokenSessions struct{}

func (brokenSessions) ActiveSessionsOf(context.Context, shared.StationId, station.OccupantId, time.Time) ([]ports.EquipmentActiveSession, error) {
	return nil, errors.New("copy down")
}
