package main_test

// Step definitions for the check-in claim rule (ADR 0071): they flip
// CLAIM_REQUIRES_CHECKIN on the scenario's wired claim use cases
// (task-claims and, when pick batching is on, work-batches), so the rule
// is still asserted through the REST boundary.

import (
	"fmt"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/cucumber/godog"
)

func (w *world) setClaimRequiresCheckIn(on bool) {
	w.handlers.ClaimNext.RequireCheckIn = on
	if w.handlers.FormWorkBatch != nil {
		w.handlers.FormWorkBatch.RequireCheckIn = on
	}
}

func (w *world) claimsRequireACheckedInStation() error {
	w.setClaimRequiresCheckIn(true)
	return nil
}

func (w *world) claimsDoNotRequireACheckedInStation() error {
	w.setClaimRequiresCheckIn(false)
	return nil
}

// pickBatchingIsOn wires POST /stations/{stationId}/work-batches as
// PICK_BATCH_MODE=on would, over the scenario's repositories, carrying the
// same check-in rule as task-claims.
func (w *world) pickBatchingIsOn() error {
	c := w.handlers.ClaimNext
	n := 0
	w.handlers.FormWorkBatch = &usecases.FormWorkBatch{
		Tasks:     c.Tasks,
		Stations:  c.Stations,
		Batches:   memory.NewWorkBatchRepo(),
		Publisher: c.Publisher,
		Clock:     c.Clock,
		NewBatchId: func() shared.BatchId {
			n++
			return shared.BatchId(fmt.Sprintf("batch-%d", n))
		},
		Mode:           usecases.BatchModeOn,
		RequireCheckIn: c.RequireCheckIn,
	}
	return nil
}

func (w *world) registerClaimCheckInSteps(sc *godog.ScenarioContext) {
	sc.Step(`^claims require a checked-in station$`, w.claimsRequireACheckedInStation)
	sc.Step(`^claims do not require a checked-in station$`, w.claimsDoNotRequireACheckedInStation)
	sc.Step(`^pick batching is on$`, w.pickBatchingIsOn)
}
