package usecases

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// EquipmentMode is the EQUIPMENT_REQUIREMENTS rollout gate (ADR 0072): off
// (the default, and the zero value) leaves every claim exactly as it was,
// shadow computes what on would refuse and only counts it, on matches the
// equipment a task needs against what the person at the station holds.
type EquipmentMode string

const (
	EquipmentOff    EquipmentMode = "off"
	EquipmentShadow EquipmentMode = "shadow"
	EquipmentOn     EquipmentMode = "on"
)

// EquipmentPolicy is the claim-side reading of EQUIPMENT_REQUIREMENTS and
// EQUIPMENT_REQUIREMENTS_SITES. Sites is the exact, case-sensitive allow
// list; empty with shadow or on means every site (ADR 0072 decision 11).
type EquipmentPolicy struct {
	Mode  EquipmentMode
	Sites []string
}

func (p EquipmentPolicy) active() bool { return p.Mode == EquipmentShadow || p.Mode == EquipmentOn }

// subject reports whether the task falls under an active policy: its site
// is listed (or the list is empty) and determinable. A task with no
// determinable site is never subject: it is matched as it always was.
// Callers hold an active policy (the claim view carries none otherwise).
func (p EquipmentPolicy) subject(t *task.Task) bool {
	site, ok := siteOfTask(t)
	if !ok {
		return false
	}
	return len(p.Sites) == 0 || slices.Contains(p.Sites, site)
}

// siteOfTask is the pick plan's site, else the site of the first location
// the task's work takes place at.
func siteOfTask(t *task.Task) (string, bool) {
	if plan := t.PickPlan(); plan != nil && plan.SiteId != "" {
		return plan.SiteId, true
	}
	for _, loc := range t.NeedLocations() {
		if site, ok := shared.SiteOfLocationCode(loc); ok {
			return site, true
		}
	}
	return "", false
}

// EquipmentClaims is the optional wiring of the equipment rule into
// ClaimNext and FormWorkBatch. The zero value is policy off: no grants are
// read and no claim is refused for equipment.
type EquipmentClaims struct {
	Policy EquipmentPolicy
	// Grants is the local copy of what each occupant's sign-on grants. Nil
	// means nobody holds anything (the registered capabilities only).
	Grants ports.EquipmentGrants
	// Sessions lists an occupant's active sessions for the station equipment
	// read (ADR 0078); the claim never reads it. Nil lists none.
	Sessions ports.EquipmentActiveSessions
	// Observer counts refusals, would-be refusals and grants read failures;
	// nil records nothing.
	Observer ports.EquipmentClaimObserver
}

// ErrEquipmentRequired is returned by ClaimNext and FormWorkBatch, policy
// on, when nothing could be claimed and at least one candidate failed ONLY
// on equipment (access:, hu:, equip:) capabilities the station and its
// occupant do not hold. Nothing is committed, so the same call succeeds
// once the grant arrives: HTTP 409 equipment-required, RETRYABLE.
var ErrEquipmentRequired = errors.New("usecases: the next task needs equipment this station does not hold")

// EquipmentRequiredError is ErrEquipmentRequired with the missing needs of
// the earliest such candidate (the closed vocabulary, nothing personal).
type EquipmentRequiredError struct {
	Missing []string
}

func (e *EquipmentRequiredError) Error() string {
	return ErrEquipmentRequired.Error() + ": " + strings.Join(e.Missing, ", ")
}

func (e *EquipmentRequiredError) Unwrap() error { return ErrEquipmentRequired }

// equipmentView is what one claim knows about equipment: the policy, and
// the effective capabilities (registered plus the occupant's grants) the
// subject tasks are matched against. Nil on the claim view means off.
type equipmentView struct {
	cfg       *EquipmentClaims
	station   shared.StationId
	occupant  *station.OccupantId
	now       time.Time
	effective shared.CapabilitySet
	// grantsFailed is set when the grants read failed while building the
	// view: effective is then the registered set only (the claim goes on,
	// the station equipment read refuses to answer, ADR 0078).
	grantsFailed bool
}

// equipmentFor builds the claim's equipment view, nil when the policy is
// off. Policy on reads the occupant's grants here, once, so the union is
// decided in one place for ClaimNext and FormWorkBatch (anchor and
// companions). Shadow reads nothing until a claim comes up empty.
func (c *claimer) equipmentFor(ctx context.Context, st *station.Station, now time.Time) *equipmentView {
	if !c.Equipment.Policy.active() {
		return nil
	}
	v := &equipmentView{cfg: &c.Equipment, station: st.Id(), occupant: st.Occupant(), now: now, effective: st.Capabilities()}
	if c.Equipment.Policy.Mode == EquipmentOn {
		v.effective, v.grantsFailed = c.effectiveWithGrants(ctx, v, st.Capabilities())
	}
	return v
}

// union is registered ∪ grants, a new set; registered itself when there are
// no grants to add.
func union(registered, grants shared.CapabilitySet) shared.CapabilitySet {
	if len(grants) == 0 {
		return registered
	}
	out := make(shared.CapabilitySet, len(registered)+len(grants))
	for c := range registered {
		out[c] = struct{}{}
	}
	for c := range grants {
		out[c] = struct{}{}
	}
	return out
}

// effectiveWithGrants is the union of the registered capabilities and the
// occupant's grants. A station nobody occupies or a nil port adds nothing;
// a failed read adds nothing either and is counted (failed = true): closed
// for equipment work, open for everything else, so a copy outage never
// blocks legacy work.
func (c *claimer) effectiveWithGrants(ctx context.Context, v *equipmentView, registered shared.CapabilitySet) (effective shared.CapabilitySet, failed bool) {
	if v.occupant == nil || c.Equipment.Grants == nil {
		return registered, false
	}
	grants, err := c.Equipment.Grants.GrantsFor(ctx, v.station, *v.occupant, v.now)
	if err != nil {
		c.logger().WarnContext(ctx, "equipment grants lookup failed; claiming with the registered capabilities only",
			"station_id", logSafe(string(v.station)), "error", logSafe(errdesc.Safe(err)))
		if c.Equipment.Observer != nil {
			c.Equipment.Observer.GrantsReadFailed(ctx)
		}
		return registered, true
	}
	return union(registered, grants), false
}

// capabilitiesFor is what t is matched against: the effective set when the
// policy is on and t is subject to it, the registered capabilities
// otherwise (exactly the legacy match).
func (v *stationTaskView) capabilitiesFor(t *task.Task) shared.CapabilitySet {
	if v.equip != nil && v.equip.cfg.Policy.Mode == EquipmentOn && v.equip.cfg.Policy.subject(t) {
		return v.equip.effective
	}
	return v.capabilities
}

// equipmentMiss collects, while the candidate loop runs, the candidates
// that failed ONLY on equipment capabilities.
type equipmentMiss struct {
	first   []string     // on: the earliest such candidate's missing needs
	taskTyp task.Type    // on: that candidate's type
	shadow  []*task.Task // shadow: every such candidate (against registered)
}

// note looks at one failed candidate. Only a capability mismatch whose
// every missing capability is in an equipment namespace counts; a task that
// also lacks a path capability is an ordinary no-claimable-task.
func (m *equipmentMiss) note(st *stationTaskView, t *task.Task, err error) {
	if st.equip == nil || !errors.Is(err, task.ErrCapabilityMismatch) || !st.equip.cfg.Policy.subject(t) {
		return
	}
	missing := missingEquipmentNeeds(t.RequiredCapabilities(), st.capabilitiesFor(t))
	if len(missing) == 0 {
		return
	}
	if st.equip.cfg.Policy.Mode == EquipmentShadow {
		m.shadow = append(m.shadow, t)
		return
	}
	if m.first == nil {
		m.first, m.taskTyp = missing, t.Type()
	}
}

// missingEquipmentNeeds is required minus held, sorted, or nil when
// anything missing is not an equipment need (or nothing is missing).
func missingEquipmentNeeds(required, held shared.CapabilitySet) []string {
	var missing []string
	for c := range required {
		if held.Contains(c) {
			continue
		}
		if !c.IsEquipmentNeed() {
			return nil
		}
		missing = append(missing, string(c))
	}
	slices.Sort(missing)
	return missing
}

// noClaim is the answer of a candidate loop that claimed nothing:
// equipment-required when policy on and a candidate failed only on
// equipment, else no-claimable-task. Shadow counts what on would have said
// and answers no-claimable-task regardless.
func (c *claimer) noClaim(ctx context.Context, st *stationTaskView, m *equipmentMiss) error {
	if st.equip == nil {
		return ErrNoClaimableTask
	}
	if st.equip.cfg.Policy.Mode == EquipmentOn {
		if m.first == nil {
			return ErrNoClaimableTask
		}
		if c.Equipment.Observer != nil {
			c.Equipment.Observer.ClaimRefused(ctx, m.taskTyp)
		}
		return &EquipmentRequiredError{Missing: m.first}
	}
	c.countWouldRefuse(ctx, st, m)
	return ErrNoClaimableTask
}

// countWouldRefuse is the shadow measurement: with the occupant's grants
// added, would any candidate that failed on equipment have been claimable?
// If none would, policy on would have refused this claim.
func (c *claimer) countWouldRefuse(ctx context.Context, st *stationTaskView, m *equipmentMiss) {
	if len(m.shadow) == 0 {
		return
	}
	v := st.equip
	effective, failed := c.effectiveWithGrants(ctx, v, st.capabilities)
	if failed {
		return
	}
	for _, t := range m.shadow {
		if effective.HasAll(t.RequiredCapabilities()) {
			return
		}
	}
	c.logger().DebugContext(ctx, "equipment rule (shadow): policy on would refuse this claim",
		"station_id", logSafe(string(v.station)), "task_type", logSafe(string(m.shadow[0].Type())))
	if c.Equipment.Observer != nil {
		c.Equipment.Observer.ClaimWouldRefuse(ctx, m.shadow[0].Type())
	}
}
