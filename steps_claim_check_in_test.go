package main_test

// Step definitions for the check-in claim rule (ADR 0071): they flip
// CLAIM_REQUIRES_CHECKIN on the wired ClaimNext of the scenario's server,
// so the rule is still asserted through the REST boundary.

import "github.com/cucumber/godog"

func (w *world) claimsRequireACheckedInStation() error {
	w.handlers.ClaimNext.RequireCheckIn = true
	return nil
}

func (w *world) claimsDoNotRequireACheckedInStation() error {
	w.handlers.ClaimNext.RequireCheckIn = false
	return nil
}

func (w *world) registerClaimCheckInSteps(sc *godog.ScenarioContext) {
	sc.Step(`^claims require a checked-in station$`, w.claimsRequireACheckedInStation)
	sc.Step(`^claims do not require a checked-in station$`, w.claimsDoNotRequireACheckedInStation)
}
