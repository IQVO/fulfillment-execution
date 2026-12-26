package http

import (
	stdhttp "net/http"
)

// equipmentWaitSweepResponse is the body of POST /equipment-wait-sweeps.
type equipmentWaitSweepResponse struct {
	Reported int `json:"reported"`
}

// PostSweepEquipmentWaits handles POST /equipment-wait-sweeps: the Clock-driven
// sweep that reports a Pending task waiting for equipment nobody at its site
// holds as TaskWaitingForEquipment, once per wait episode (ADR 0077). A
// collection-level action like POST /cpt-miss-sweeps, behind the same
// Idempotency-Key middleware. With EQUIPMENT_REQUIREMENTS=off nothing is wired
// (SweepEquipmentWaits is nil): the route answers 200 with reported 0 without
// reading anything, so the CronJob that is on by default stays green.
func (h *Handlers) PostSweepEquipmentWaits(w stdhttp.ResponseWriter, r *stdhttp.Request) {
	if h.SweepEquipmentWaits == nil {
		writeJSON(w, stdhttp.StatusOK, equipmentWaitSweepResponse{})
		return
	}
	reported, err := h.SweepEquipmentWaits.Execute(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, stdhttp.StatusOK, equipmentWaitSweepResponse{Reported: reported})
}
