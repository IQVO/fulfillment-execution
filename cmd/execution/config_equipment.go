package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// equipmentMode is the rollout gate of equipment requirements (ADR 0072,
// decision 2).
type equipmentMode string

const (
	// equipmentOff is the default: nothing consumes, derives or enforces.
	equipmentOff equipmentMode = "off"
	// equipmentShadow fills the copies and counts what "on" would do.
	equipmentShadow equipmentMode = "shadow"
	// equipmentOn stamps needs on new tasks and enforces them at claim.
	equipmentOn equipmentMode = "on"
)

// equipmentBootConfig is the validated equipment policy. It is parsed onto
// bootConfig; in off nothing reads it, so it changes no behaviour.
type equipmentBootConfig struct {
	mode equipmentMode
	// sites is the EQUIPMENT_REQUIREMENTS_SITES allow-list: trimmed,
	// case-sensitive, deduplicated in first-seen order. Empty means every
	// site while the mode is shadow or on (ADR 0072, decision 11).
	sites []string
	// layoutGroup is FACILITY_LAYOUT_CONSUMER_GROUP: required once the mode is
	// shadow or on (the consumer that fills the layout copy runs under it),
	// unused in off (ADR 0073).
	layoutGroup string
	// equipmentGroup is EQUIPMENT_CONSUMER_GROUP: required once the mode is
	// shadow or on (the consumer that fills the equipment copy runs under
	// it), unused in off (ADR 0074).
	equipmentGroup string
	// waitGrace is EQUIPMENT_WAIT_GRACE: how long the stall sweep must have
	// seen a task waiting for equipment nobody holds before it reports it
	// (ADR 0077). A positive Go duration, five minutes when unset; checked in
	// every mode and inert in off.
	waitGrace time.Duration
}

// defaultWaitGrace is EQUIPMENT_WAIT_GRACE when it is unset (ADR 0077).
const defaultWaitGrace = 5 * time.Minute

// parseEquipmentBootConfig validates EQUIPMENT_REQUIREMENTS (off|shadow|on;
// unset and empty are off, anything else is an error naming the variable,
// the CLAIM_REQUIRES_CHECKIN pattern of ADR 0071) and
// EQUIPMENT_REQUIREMENTS_SITES (a comma list of site ids; an empty entry is
// an error). Both are checked in every mode so a typo fails before the flip,
// not at it. Every problem is reported at once.
func parseEquipmentBootConfig(rawMode, rawSites string) (equipmentBootConfig, error) {
	var errs []error
	cfg := equipmentBootConfig{mode: equipmentOff}
	switch equipmentMode(rawMode) {
	case "", equipmentOff:
	case equipmentShadow:
		cfg.mode = equipmentShadow
	case equipmentOn:
		cfg.mode = equipmentOn
	default:
		errs = append(errs, fmt.Errorf("EQUIPMENT_REQUIREMENTS: %q is not off, shadow or on", rawMode))
	}
	sites, err := parseEquipmentSites(rawSites)
	if err != nil {
		errs = append(errs, err)
	}
	cfg.sites = sites
	if err := errors.Join(errs...); err != nil {
		return equipmentBootConfig{}, err
	}
	return cfg, nil
}

// loadEquipmentBootConfig reads the five equipment variables. The consumer
// groups are checked on their own, from the raw mode, so they are reported
// together with a typo in the other two instead of hiding behind it.
func loadEquipmentBootConfig(env func(string) string) (equipmentBootConfig, error) {
	cfg, err := parseEquipmentBootConfig(env("EQUIPMENT_REQUIREMENTS"), env("EQUIPMENT_REQUIREMENTS_SITES"))
	rawMode := equipmentMode(env("EQUIPMENT_REQUIREMENTS"))
	layoutGroup, layoutErr := parseLayoutConsumerGroup(rawMode, env("FACILITY_LAYOUT_CONSUMER_GROUP"))
	equipmentGroup, equipmentErr := parseEquipmentConsumerGroup(rawMode, env("EQUIPMENT_CONSUMER_GROUP"))
	grace, graceErr := parseWaitGrace(env("EQUIPMENT_WAIT_GRACE"))
	if err := errors.Join(err, layoutErr, equipmentErr, graceErr); err != nil {
		return equipmentBootConfig{}, err
	}
	cfg.layoutGroup, cfg.equipmentGroup, cfg.waitGrace = layoutGroup, equipmentGroup, grace
	return cfg, nil
}

// parseWaitGrace reads EQUIPMENT_WAIT_GRACE: a positive Go duration, five
// minutes when unset or blank. Anything else is an error naming the variable.
func parseWaitGrace(raw string) (time.Duration, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return defaultWaitGrace, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("EQUIPMENT_WAIT_GRACE %q: want a positive Go duration such as 300s", raw)
	}
	return d, nil
}

// parseEquipmentSites splits the allow-list. A blank value is the empty
// list; an empty entry inside a non-blank value ("A,,B", "A,") is a typo
// and is refused rather than skipped.
func parseEquipmentSites(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var sites []string
	for _, part := range strings.Split(raw, ",") {
		site := strings.TrimSpace(part)
		if site == "" {
			return nil, fmt.Errorf("EQUIPMENT_REQUIREMENTS_SITES: empty entry in %q", raw)
		}
		if !slices.Contains(sites, site) {
			sites = append(sites, site)
		}
	}
	return sites, nil
}

// appliesToSite reports whether a task of that site is subject to the
// policy: never in off, never for a task whose site cannot be determined
// (the empty string), and, in shadow and on, when the allow-list is empty
// (every site) or names the site exactly.
func (c equipmentBootConfig) appliesToSite(site string) bool {
	if c.mode == equipmentOff || site == "" {
		return false
	}
	return len(c.sites) == 0 || slices.Contains(c.sites, site)
}
