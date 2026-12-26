package main_test

import (
	"encoding/json"
	"net/http"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// reportsShort posts the short-pick report (ADR 0080) for the claimed task.
func (w *world) reportsShort(stationId, report string) error {
	body := map[string]any{}
	if err := json.Unmarshal([]byte(report), &body); err != nil {
		return err
	}
	body["stationId"] = stationId
	w.handlers.ReportPickShortage = &usecases.ReportPickShortage{Tasks: w.handlers.CompleteTask.Tasks, Publisher: w.publisher, Clock: w.clock}
	return w.do(http.MethodPost, "/tasks/"+w.claimedTaskId+"/pick-shortages", body)
}
