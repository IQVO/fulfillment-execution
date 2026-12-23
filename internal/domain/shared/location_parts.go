package shared

import "strings"

// levelSegment is the index of the level segment in a facility-layout
// LocationCode (site-area-zone-aisle-bay-level-position).
const levelSegment = 5

// aisleSegments is how many leading segments make up an aisle id: facility-layout
// names an aisle by its zone id (site-area-zone) plus its own code.
const aisleSegments = 4

// splitLocationCode splits a well-formed seven-segment code and reports false
// for anything else; the rule SiteOfLocationCode, AisleOfLocationCode and
// LevelOfLocationCode share.
func splitLocationCode(code string) ([]string, bool) {
	parts := strings.Split(code, "-")
	if len(parts) != locationCodeSegments {
		return nil, false
	}
	for _, p := range parts {
		if p == "" {
			return nil, false
		}
	}
	return parts, true
}

// AisleOfLocationCode returns the aisle id of a well-formed facility-layout
// LocationCode: its first four segments joined (site-area-zone-aisle), which
// is the id facility-layout gives the aisle. It is false for a code with any
// other number of segments or an empty segment. Like SiteOfLocationCode it is
// a pure string rule, never a lookup into another context.
func AisleOfLocationCode(code string) (string, bool) {
	parts, ok := splitLocationCode(code)
	if !ok {
		return "", false
	}
	return strings.Join(parts[:aisleSegments], "-"), true
}

// LevelOfLocationCode returns the level segment (the sixth of seven) of a
// well-formed facility-layout LocationCode, false for anything else.
func LevelOfLocationCode(code string) (string, bool) {
	parts, ok := splitLocationCode(code)
	if !ok {
		return "", false
	}
	return parts[levelSegment], true
}
