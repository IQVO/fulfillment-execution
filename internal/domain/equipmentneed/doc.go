// Package equipmentneed derives the equipment a task's work needs from the
// facts of the places it is worked at (ADR 0072): the access class of the
// aisle level (a lift for a high level, a step for a low rack) and the handling
// unit of the slot (a pallet). The result is a set of the existing
// shared.Capability type in the namespaces access: and hu:, matched at claim
// exactly like a path capability; the domain never learns a unit id or a
// command (ADR 0015).
//
// The package is pure: the facts arrive through the LayoutView port, filled
// from local copies of facility-layout's events by adapters. FLOOR derives
// nothing, and a location with no layout fact derives nothing, so a task
// without layout facts is exactly the legacy task.
package equipmentneed
