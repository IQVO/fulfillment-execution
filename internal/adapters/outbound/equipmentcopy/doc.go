// Package equipmentcopy is the local copy of the equipment-management facts
// that decide what the person at a station holds (ADR 0074, ADR 0072): the
// status and version of each unit and the sessions of people signed on to
// units. It is written by the equipment consumer (through
// usecases.ApplyEquipmentEvent, deduped on the CloudEvents id in the same
// transaction) and read by the claim through ports.EquipmentGrants. Nothing
// here calls equipment-management.
//
// Two implementations of one contract (repotest.RunEquipmentCopy):
// PostgresStore (production, migration 0031) and MemoryStore (unit tests; the
// runtime binary never imports it).
package equipmentcopy

import (
	"slices"
	"strings"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// usableStatus reports whether a unit of that status lends its sessions'
// capabilities: only AVAILABLE and IN_USE do (ADR 0074 decision 7).
func usableStatus(status string) bool { return ports.EquipmentStatusGrants(status) }

// sortedCapabilities is the stored form of a capability set: sorted, so the
// same set is always the same array.
func sortedCapabilities(set shared.CapabilitySet) []string {
	out := make([]string, 0, len(set))
	for c := range set {
		out = append(out, string(c))
	}
	slices.Sort(out)
	return out
}

// sortActive orders sessions by start, then by session id compared bytewise
// (the order Postgres gives with COLLATE "C").
func sortActive(sessions []ports.EquipmentActiveSession) {
	slices.SortFunc(sessions, func(a, b ports.EquipmentActiveSession) int {
		if c := a.StartedAt.Compare(b.StartedAt); c != 0 {
			return c
		}
		return strings.Compare(a.SessionId, b.SessionId)
	})
}
