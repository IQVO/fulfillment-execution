package http_test

import (
	"encoding/json"
	stdhttp "net/http"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/inbound/http"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

const equipmentRequiredType = "https://errors.fulfillment-execution.warehouse-systems.dev/equipment-required"

// seedLiftPick stores a PICK at WH1 that needs access:LIFT_HIGH.
func seedLiftPick(t *testing.T, tasks *memory.TaskRepo, id string, cpt time.Time) {
	t.Helper()
	plan, err := task.NewPickPlan("SKU-1", 1, "EACH", "WH1", "WH1-A-01-01-01-06-01")
	if err != nil {
		t.Fatalf("pick plan: %v", err)
	}
	tk := task.New(shared.TaskId(id), task.Pick, shared.NewCPT(cpt), shared.OrderRef("o-"+id),
		shared.NewCapabilitySet("pick", "access:LIFT_HIGH"), false, false).WithPickPlan(&plan, 0)
	if err := tasks.Save(t.Context(), tk); err != nil {
		t.Fatalf("seed: %v", err)
	}
}

// With the equipment rule on, a claim of a task whose needs the person at
// the station does not hold answers 409 equipment-required naming the
// missing needs; once the sign-on is applied the SAME request claims.
func TestPostClaimNext_EquipmentRequiredIs409ThenClaims(t *testing.T) {
	h, tasks, stations, _, clock := newTestHandlers()
	grants := memory.NewEquipmentGrants()
	h.ClaimNext.Equipment = usecases.EquipmentClaims{Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn}, Grants: grants}
	srv := http.NewRouter(h, nil)
	st := station.New("s1", shared.NewCapabilitySet("pick"))
	_ = st.CheckIn("worker-1")
	_ = stations.Save(t.Context(), st)
	seedLiftPick(t, tasks, "lift-1", clock.Now().Add(time.Hour))

	rec := doJSON(t, srv, stdhttp.MethodPost, "/stations/s1/task-claims", map[string]any{"taskType": "PICK"})
	assertProblemDetails(t, rec, stdhttp.StatusConflict, equipmentRequiredType, "/stations/s1/task-claims")
	var problem struct{ Title, Detail string }
	if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil {
		t.Fatalf("problem body: %v", err)
	}
	if problem.Title != "The next task needs equipment this station does not hold" || !strings.HasSuffix(problem.Detail, ": access:LIFT_HIGH") {
		t.Fatalf("title/detail = %q / %q", problem.Title, problem.Detail)
	}

	grants.SignOn("s1", "worker-1", clock.Now().Add(-time.Minute), "access:LIFT_HIGH")
	if rec := doJSON(t, srv, stdhttp.MethodPost, "/stations/s1/task-claims", map[string]any{"taskType": "PICK"}); rec.Code != stdhttp.StatusOK {
		t.Fatalf("claim after sign-on = %d: %s", rec.Code, rec.Body.String())
	}
}

// Policy off (the default): the same pool answers the legacy
// no-claimable-task, so no client sees a new problem type until the flip.
func TestPostClaimNext_EquipmentOffKeepsTheLegacyAnswer(t *testing.T) {
	h, tasks, stations, _, clock := newTestHandlers()
	srv := http.NewRouter(h, nil)
	_ = stations.Save(t.Context(), station.New("s1", shared.NewCapabilitySet("pick")))
	seedLiftPick(t, tasks, "lift-1", clock.Now().Add(time.Hour))
	rec := doJSON(t, srv, stdhttp.MethodPost, "/stations/s1/task-claims", map[string]any{"taskType": "PICK"})
	assertProblemDetails(t, rec, stdhttp.StatusConflict,
		"https://errors.fulfillment-execution.warehouse-systems.dev/no-claimable-task", "/stations/s1/task-claims")
}

// The work-batch route shares the claimer, so it answers the same refusal.
func TestPostFormWorkBatch_EquipmentRequiredIs409(t *testing.T) {
	srv, form, tasks, clock := newWorkBatchServer(t)
	form.Equipment = usecases.EquipmentClaims{Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn}, Grants: memory.NewEquipmentGrants()}
	seedLiftPick(t, tasks, "lift-1", clock.Now().Add(time.Hour))
	rec := doJSON(t, srv, stdhttp.MethodPost, "/stations/stn-1/work-batches", nil)
	assertProblemDetails(t, rec, stdhttp.StatusConflict, equipmentRequiredType, "/stations/stn-1/work-batches")
}
