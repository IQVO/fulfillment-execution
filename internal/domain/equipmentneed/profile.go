package equipmentneed

// AisleProfile is what facility-layout declares about how an aisle is worked:
// a default access class for the whole aisle and, optionally, a class per
// level (key: the level segment of a location code, e.g. "06").
type AisleProfile struct {
	AccessClass string
	LevelAccess map[string]string
}

// ClassAt resolves the access class of one level: a non-empty entry for that
// level wins (even FLOOR: a floor level in a high aisle), otherwise the
// aisle's own class. ok is false when neither is declared.
func (p AisleProfile) ClassAt(level string) (class string, ok bool) {
	if c := p.LevelAccess[level]; c != "" {
		return c, true
	}
	if p.AccessClass != "" {
		return p.AccessClass, true
	}
	return "", false
}
