package http_test

import (
	"context"
	"encoding/json"
	stdhttp "net/http"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/inbound/http"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

func reportedOf(t *testing.T, body []byte) int {
	t.Helper()
	var resp struct {
		Reported *int `json:"reported"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || resp.Reported == nil {
		t.Fatalf("body %q: want {\"reported\": n} (%v)", body, err)
	}
	return *resp.Reported
}

// With the policy off nothing is wired: the route answers 200 with reported 0,
// like a sweep that found nothing, so a CronJob that is on by default stays
// green (ADR 0079 decision 8).
func TestPostEquipmentWaitSweep_OffAnswersLikeANoOp(t *testing.T) {
	h, _, _, _, _ := newTestHandlers() // no SweepEquipmentWaits
	srv := http.NewRouter(h, nil)
	rec := doJSON(t, srv, stdhttp.MethodPost, "/equipment-wait-sweeps", nil)
	if rec.Code != stdhttp.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if n := reportedOf(t, rec.Body.Bytes()); n != 0 {
		t.Fatalf("reported = %d, want 0", n)
	}
}

func TestPostEquipmentWaitSweep_ReportsAWaitingTaskOnceTheGraceHasRun(t *testing.T) {
	h, tasks, _, _, clock := newTestHandlers()
	publisher := events.NewBufferedPublisher()
	h.SweepEquipmentWaits = &usecases.SweepEquipmentWaits{
		Tasks: tasks, Sites: equipmentcopy.NewMemoryStore(), Publisher: publisher, Clock: clock,
		Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn}, Grace: 5 * time.Minute,
	}
	srv := http.NewRouter(h, nil)
	tk := task.New("t-1", task.Pick, shared.NewCPT(clock.Now().Add(time.Hour)), "o-1",
		shared.NewCapabilitySet("pick", "access:LIFT_HIGH"), false, false)
	plan, err := task.NewPickPlan("SKU-1", 1, "EACH", "WH1", "WH1-A-01-01-01-06-01")
	if err != nil {
		t.Fatal(err)
	}
	if err := tasks.Save(t.Context(), tk.WithPickPlan(&plan, 0)); err != nil {
		t.Fatal(err)
	}

	if n := reportedOf(t, doJSON(t, srv, stdhttp.MethodPost, "/equipment-wait-sweeps", nil).Body.Bytes()); n != 0 {
		t.Fatalf("first pass reported %d, want 0 (it notes the wait)", n)
	}
	clock.Advance(5 * time.Minute)
	rec := doJSON(t, srv, stdhttp.MethodPost, "/equipment-wait-sweeps", nil)
	if rec.Code != stdhttp.StatusOK || reportedOf(t, rec.Body.Bytes()) != 1 {
		t.Fatalf("second pass: %d %s, want 200 and reported 1", rec.Code, rec.Body.String())
	}
	if got := len(publisher.Events()); got != 1 || publisher.Events()[0].EventName() != "TaskWaitingForEquipment" {
		t.Fatalf("events = %v, want one TaskWaitingForEquipment", publisher.Events())
	}
}

// A failed sweep is a 5xx problem, never a 200.
func TestPostEquipmentWaitSweep_AFailureIs500(t *testing.T) {
	h, tasks, _, _, clock := newTestHandlers()
	h.SweepEquipmentWaits = &usecases.SweepEquipmentWaits{
		Tasks: tasks, Sites: failingSites{}, Publisher: events.NewBufferedPublisher(), Clock: clock,
		Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn}, Grace: time.Minute,
	}
	tk := task.New("t-1", task.Pick, shared.NewCPT(clock.Now().Add(time.Hour)), "o-1", shared.NewCapabilitySet("pick", "access:LIFT_HIGH"), false, false)
	plan, _ := task.NewPickPlan("SKU-1", 1, "EACH", "WH1", "WH1-A-01-01-01-06-01")
	_ = tasks.Save(t.Context(), tk.WithPickPlan(&plan, 0))
	rec := doJSON(t, http.NewRouter(h, nil), stdhttp.MethodPost, "/equipment-wait-sweeps", nil)
	if rec.Code != stdhttp.StatusInternalServerError {
		t.Fatalf("expected 500, got %d: %s", rec.Code, rec.Body.String())
	}
}

type failingSites struct{}

func (failingSites) GrantsAtSite(_ context.Context, _ string, _ time.Time) (shared.CapabilitySet, error) {
	return nil, stdhttp.ErrAbortHandler
}

var _ ports.EquipmentSiteGrants = failingSites{}
