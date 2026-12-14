package http_test

import (
	"context"
	"encoding/json"
	stdhttp "net/http"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/inbound/http"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

// With the check-in rule on (ADR 0071), POST /stations/{id}/task-claims at
// a station nobody is checked in at answers 409 station-not-checked-in;
// after a check-in the same claim is served.
func TestPostClaimNext_StationNotCheckedInIs409(t *testing.T) {
	h, _, stations, _, clock := newTestHandlers()
	h.ClaimNext.RequireCheckIn = true
	srv := http.NewRouter(h, nil)
	_ = stations.Save(context.TODO(), station.New("s1", shared.NewCapabilitySet("pick")))
	doJSON(t, srv, stdhttp.MethodPost, "/tasks", map[string]any{
		"type": "PICK", "cpt": clock.Now().Add(time.Hour), "orderRef": "order-1", "requiredCapabilities": []string{"pick"},
	})

	rec := doJSON(t, srv, stdhttp.MethodPost, "/stations/s1/task-claims", map[string]any{"taskType": "PICK"})
	assertProblemDetails(t, rec, stdhttp.StatusConflict,
		"https://errors.fulfillment-execution.warehouse-systems.dev/station-not-checked-in",
		"/stations/s1/task-claims")
	var problem struct{ Title, Detail string }
	if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil {
		t.Fatalf("problem body: %v", err)
	}
	if problem.Title != "Nobody is checked in at this station" || problem.Detail != "usecases: station has no checked-in occupant" {
		t.Fatalf("title/detail = %q / %q", problem.Title, problem.Detail)
	}

	if rec := doJSON(t, srv, stdhttp.MethodPost, "/stations/s1/check-ins", map[string]any{"occupantId": "worker-1"}); rec.Code != stdhttp.StatusOK {
		t.Fatalf("check-in = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doJSON(t, srv, stdhttp.MethodPost, "/stations/s1/task-claims", map[string]any{"taskType": "PICK"}); rec.Code != stdhttp.StatusOK {
		t.Fatalf("claim after check-in = %d: %s", rec.Code, rec.Body.String())
	}
}
