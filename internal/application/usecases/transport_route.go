package usecases

import (
	"fmt"
	"strings"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// TransportInput is what a task-creating caller knows about the container
// a task needs: the container's LPN and, for a goods-to-person PICK, the
// station it goes to. Nothing on the wire carries either today (ruling
// P5b-R3): the zero value means "no transport", and a task created with it
// behaves exactly as before.
type TransportInput struct {
	ContainerID string
	Station     string
	// Destination is where a REPLENISH container goes: a station id or a
	// handoff LocationCode MFC can resolve. The pick-face bin code is not
	// one, so it is never used as the wire destination.
	Destination string
}

// TransportRoute is where a transport goes and why.
type TransportRoute struct {
	Purpose     string
	Source      string
	Destination string
	Priority    string
	DueBy       time.Time
}

// asrsLogicalLocation derives the AS/RS logical location
// (<site>-AUTO-ASRS-<asrsId>-00-00-S, plan 05a D14) from any location code
// of that AS/RS (<site>-AUTO-ASRS-<asrsId>-<level>-<bay>-<position>). It
// is a pure string rule, never a lookup into facility-layout; ok is false
// for a code that is not an AutomatedStorage slot.
func asrsLogicalLocation(code string) (string, bool) {
	parts := strings.Split(code, "-")
	if len(parts) != 7 || parts[1] != "AUTO" || parts[2] != "ASRS" {
		return "", false
	}
	for _, p := range parts {
		if p == "" {
			return "", false
		}
	}
	return fmt.Sprintf("%s-AUTO-ASRS-%s-00-00-S", parts[0], parts[3]), true
}

// DeriveTransportRoute maps a task to the first transport it needs (D4): a
// REPLENISH task whose planned from_bin is an AutomatedStorage slot
// requests REPLENISH from the AS/RS logical location to the destination
// the producer names (TransportInput.Destination); a PICK task whose pick plan's from_bin is an AutomatedStorage slot
// requests PICK to station. ok is false for every other task (and for a
// PICK without a station or a REPLENISH without a destination: nowhere to
// send it — the pick-face bin code is never sent in its place, MFC cannot
// resolve it).
//
// Priority: URGENT when the replenishment request is URGENT or the CPT is
// missed-or-now; otherwise NORMAL. The repo has no "within N minutes of
// CPT" urgency threshold to reuse, so none is invented (flagged in the
// task 3 report). due_by is the task's CPT.
func DeriveTransportRoute(t *task.Task, in TransportInput, now time.Time) (TransportRoute, bool) {
	route := TransportRoute{Priority: ports.TransportPriorityNormal, DueBy: t.CPT().Time()}
	if !now.Before(t.CPT().Time()) {
		route.Priority = ports.TransportPriorityUrgent
	}
	switch {
	case t.Type() == task.Replenish && t.Replenishment() != nil:
		move := t.Replenishment()
		if in.Destination == "" {
			return TransportRoute{}, false
		}
		src, ok := asrsLogicalLocation(move.FromBin)
		if !ok {
			return TransportRoute{}, false
		}
		if move.Priority == task.ReplenishmentPriorityUrgent {
			route.Priority = ports.TransportPriorityUrgent
		}
		route.Purpose, route.Source, route.Destination = ports.TransportPurposeReplenish, src, in.Destination
		return route, true
	case t.Type() == task.Pick && t.PickPlan() != nil && in.Station != "":
		src, ok := asrsLogicalLocation(t.PickPlan().FromBin)
		if !ok {
			return TransportRoute{}, false
		}
		route.Purpose, route.Source, route.Destination = ports.TransportPurposePick, src, in.Station
		return route, true
	}
	return TransportRoute{}, false
}

// DeriveReturnRoute is the RETURN leg of a goods-to-person pick (D4c): the
// container goes from the station the pick was worked at back to the AS/RS
// logical location of the pick's from_bin. ok is false when the task is
// not such a pick.
func DeriveReturnRoute(t *task.Task, station string, now time.Time) (TransportRoute, bool) {
	if t.Type() != task.Pick || t.PickPlan() == nil || station == "" {
		return TransportRoute{}, false
	}
	dst, ok := asrsLogicalLocation(t.PickPlan().FromBin)
	if !ok {
		return TransportRoute{}, false
	}
	due := t.CPT().Time()
	if due.Before(now) {
		due = now
	}
	return TransportRoute{Purpose: ports.TransportPurposeReturn, Source: station, Destination: dst,
		Priority: ports.TransportPriorityNormal, DueBy: due}, true
}
