package equipmentneed

import (
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// ClassFloor is the access class that needs nothing beyond walking.
const ClassFloor = "FLOOR"

// HandlingUnitPallet is the one slot handling unit that derives a need: a
// slot that takes whole pallets. EACH and CASE slots need nothing.
const HandlingUnitPallet = "PALLET"

// LayoutView answers the two questions Derive asks of the layout copies.
// Absence ("no profile", "no slot row") is ok == false and means no
// requirement; an adapter that cannot read its copy returns an error to ITS
// caller instead (the creation use case), never a silent miss.
type LayoutView interface {
	// AccessClassOf is the access class of one level of one aisle (aisleId is
	// the first four segments of a location code, level its sixth).
	AccessClassOf(aisleId, level string) (class string, ok bool)
	// HandlingUnitOf is the handling unit the slot at a location code takes.
	HandlingUnitOf(locationCode string) (unit string, ok bool)
}

// Derive returns the equipment capabilities the work at locations needs:
//
//   - access:<class> for each location whose resolved class is present and not
//     FLOOR. A class this service does not know yet still derives its own
//     need (an unmet need shows at claim, a silent gap does not); a malformed
//     class token is ignored.
//   - hu:pallet for each location of a REPLENISH or RELOCATE task whose slot
//     takes PALLET. A PICK (EACH or CASE) and the other types never derive a
//     handling need and never consult the slot copy.
//
// A location that is not a well-formed facility-layout code has no aisle and
// no level and derives nothing; a nil layout derives nothing. The result is
// never nil and is independent of the order of locations.
func Derive(taskType task.Type, locations []string, layout LayoutView) shared.CapabilitySet {
	needs := shared.NewCapabilitySet()
	if layout == nil {
		return needs
	}
	wantsHandling := taskType == task.Replenish || taskType == task.Relocate
	for _, loc := range locations {
		aisle, aok := shared.AisleOfLocationCode(loc)
		level, lok := shared.LevelOfLocationCode(loc)
		if !aok || !lok {
			continue
		}
		if class, ok := layout.AccessClassOf(aisle, level); ok && class != ClassFloor && validToken(class) {
			needs[shared.AccessNeed(class)] = struct{}{}
		}
		if !wantsHandling {
			continue
		}
		if unit, ok := layout.HandlingUnitOf(loc); ok && unit == HandlingUnitPallet {
			needs[shared.HandlingNeed("pallet")] = struct{}{}
		}
	}
	return needs
}

// validToken reports whether s is an access class token: an uppercase letter
// followed by uppercase letters, digits or underscores.
func validToken(s string) bool {
	if s == "" || s[0] < 'A' || s[0] > 'Z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}
