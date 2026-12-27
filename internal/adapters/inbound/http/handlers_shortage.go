package http

import (
	"encoding/json"
	"math"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// pickShortageRequest is POST /tasks/{id}/pick-shortages (ADR 0080).
// Pointers tell an absent field from an explicit 0 / "".
type pickShortageRequest struct {
	StationId      string  `json:"stationId"`
	Reason         string  `json:"reason"`
	PickedQuantity *int    `json:"pickedQuantity"`
	BinId          *string `json:"binId,omitempty"`
	SKU            *string `json:"sku,omitempty"`
}

func (r pickShortageRequest) validate() string {
	switch {
	case r.StationId == "":
		return stationIDRequired
	case r.Reason == "":
		return "reason is required"
	case r.PickedQuantity == nil:
		return "pickedQuantity is required"
	case *r.PickedQuantity < 0 || *r.PickedQuantity > math.MaxInt32:
		return "pickedQuantity must be between 0 and 2147483647"
	case r.BinId != nil && isBlankPerContract(*r.BinId):
		return "binId must not be blank"
	case r.SKU != nil && isBlankPerContract(*r.SKU):
		return "sku must not be blank"
	default:
		return ""
	}
}

func (r pickShortageRequest) report() task.PickShortageReport {
	out := task.PickShortageReport{Reason: task.ShortageReason(r.Reason), PickedQuantity: *r.PickedQuantity}
	if r.BinId != nil {
		out.BinId = *r.BinId
	}
	if r.SKU != nil {
		out.SKU = *r.SKU
	}
	return out
}

// PostPickShortage handles POST /tasks/{id}/pick-shortages.
func (h *Handlers) PostPickShortage(w http.ResponseWriter, r *http.Request) {
	var req pickShortageRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeBadRequest(w, r, "invalid request body")
		return
	}
	if msg := req.validate(); msg != "" {
		writeBadRequest(w, r, msg)
		return
	}
	if err := h.ReportPickShortage.Execute(r.Context(), shared.TaskId(chi.URLParam(r, "id")), shared.StationId(req.StationId), req.report()); err != nil {
		writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
