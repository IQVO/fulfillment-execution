package usecases_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// tb is the part of testing.T the fixture helpers use, so a rapid property
// can drive them too.
type tb interface {
	Helper()
	Fatalf(format string, args ...any)
}

// equipFixture is ClaimNext over in-memory doubles with the equipment rule
// wired to an in-memory grants fake and a recording observer.
type equipFixture struct {
	h      *harness
	grants *memory.EquipmentGrants
	obs    *recordingEquipObserver
	claim  *usecases.ClaimNext
	ctx    context.Context
}

type recordingEquipObserver struct {
	refused, would, readFailed int
	refusedTypes               []task.Type
}

func (o *recordingEquipObserver) ClaimRefused(_ context.Context, tt task.Type) {
	o.refused++
	o.refusedTypes = append(o.refusedTypes, tt)
}
func (o *recordingEquipObserver) ClaimWouldRefuse(context.Context, task.Type) { o.would++ }
func (o *recordingEquipObserver) GrantsReadFailed(context.Context)            { o.readFailed++ }

var _ ports.EquipmentClaimObserver = (*recordingEquipObserver)(nil)

func newEquipFixture(mode usecases.EquipmentMode, sites ...string) *equipFixture {
	h := newHarness()
	f := &equipFixture{h: h, grants: memory.NewEquipmentGrants(), obs: &recordingEquipObserver{}, ctx: context.Background()}
	f.claim = &usecases.ClaimNext{Tasks: h.tasks, Stations: h.stations, Publisher: h.publisher, Clock: h.clock,
		Equipment: usecases.EquipmentClaims{Policy: usecases.EquipmentPolicy{Mode: mode, Sites: sites}, Grants: f.grants, Observer: f.obs}}
	return f
}

// station registers s1 with the given capabilities, checked in by occupant
// unless it is empty.
func (f *equipFixture) station(t tb, occupant string, caps ...shared.Capability) {
	t.Helper()
	st := station.New("s1", shared.NewCapabilitySet(caps...))
	if occupant != "" {
		if err := st.CheckIn(station.OccupantId(occupant)); err != nil {
			t.Fatalf("check in: %v", err)
		}
	}
	if err := f.h.stations.Save(f.ctx, st); err != nil {
		t.Fatalf("save station: %v", err)
	}
}

// pick seeds a PENDING PICK at the site with the required capabilities and
// a CPT offset minutes after the epoch.
func (f *equipFixture) pick(t tb, id, site string, cptMin int, required ...shared.Capability) *task.Task {
	t.Helper()
	tk := task.New(shared.TaskId(id), task.Pick, shared.NewCPT(epoch.Add(time.Duration(cptMin)*time.Minute)), shared.OrderRef("o-"+id), shared.NewCapabilitySet(required...), false, false)
	plan, err := task.NewPickPlan("SKU-1", 1, "EACH", site, site+"-A-01-01-01-06-01")
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	tk = tk.WithPickPlan(&plan, 0)
	if err := f.h.tasks.Save(f.ctx, tk); err != nil {
		t.Fatalf("seed: %v", err)
	}
	return tk
}

const (
	lift    = shared.Capability("access:LIFT_HIGH")
	pallet  = shared.Capability("hu:pallet")
	reachTr = shared.Capability("equip:reach-truck")
)

// poison is a grants read that must never happen.
type poison struct{ t *testing.T }

func (p poison) GrantsFor(context.Context, shared.StationId, station.OccupantId, time.Time) (shared.CapabilitySet, error) {
	p.t.Helper()
	panic("equipment grants were read although the policy is off")
}

// Policy off is the default and is byte-identical to a build without the
// feature: the grants port is never read, a task needing equipment is
// answered no-claimable-task, one that needs none is claimed.
func TestClaimNext_EquipmentOffReadsNoGrantsAndRefusesNothing(t *testing.T) {
	for _, mode := range []usecases.EquipmentMode{"", usecases.EquipmentOff} {
		t.Run("mode "+string(mode), func(t *testing.T) {
			f := newEquipFixture(mode)
			f.claim.Equipment.Grants = poison{t}
			f.station(t, "a", "pick")
			f.pick(t, "needs", "WH1", 1, "pick", lift)
			published := len(f.h.publisher.Events())

			_, err := f.claim.Execute(f.ctx, "s1", task.Pick)
			assertRefusedClaim(t, f.h, "needs", published, err, usecases.ErrNoClaimableTask)
			if errors.Is(err, usecases.ErrEquipmentRequired) {
				t.Fatal("off must never answer equipment-required")
			}

			f.pick(t, "plain", "WH1", 2, "pick")
			got, err := f.claim.Execute(f.ctx, "s1", task.Pick)
			if err != nil || got.Id() != "plain" {
				t.Fatalf("claim = %v, %v; want plain", got, err)
			}
		})
	}
}

// With a nil grants port and the policy off the use case is exactly the one
// that existed before the feature (zero value of the new field).
func TestClaimNext_ZeroEquipmentFieldIsLegacy(t *testing.T) {
	h := newHarness()
	claim := &usecases.ClaimNext{Tasks: h.tasks, Stations: h.stations, Publisher: h.publisher, Clock: h.clock}
	_ = h.stations.Save(context.Background(), station.New("s1", shared.NewCapabilitySet("pick")))
	f := &equipFixture{h: h, ctx: context.Background()}
	f.pick(t, "needs", "WH1", 1, "pick", lift)
	if _, err := claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrNoClaimableTask) {
		t.Fatalf("err = %v, want no-claimable-task", err)
	}
}

// a task whose needs are not covered is refused and named.
func TestClaimNext_EquipmentOn_ATaskWhoseNeedsAreNotCoveredIsRefusedAndNamed(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick")
	f.pick(t, "high", "WH1", 1, "pick", lift, pallet)
	published := len(f.h.publisher.Events())

	_, err := f.claim.Execute(f.ctx, "s1", task.Pick)
	assertRefusedClaim(t, f.h, "high", published, err, usecases.ErrEquipmentRequired)
	for _, want := range []string{string(lift), string(pallet)} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("detail %q does not name %s", err, want)
		}
	}
	if f.obs.refused != 1 || f.obs.refusedTypes[0] != task.Pick {
		t.Errorf("refusals counted = %d %v, want 1 [PICK]", f.obs.refused, f.obs.refusedTypes)
	}
}

// only the missing needs are named.
func TestClaimNext_EquipmentOn_OnlyTheMissingNeedsAreNamed(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick", lift)
	f.pick(t, "high", "WH1", 1, "pick", lift, pallet)
	_, err := f.claim.Execute(f.ctx, "s1", task.Pick)
	if !errors.Is(err, usecases.ErrEquipmentRequired) || strings.Contains(err.Error(), string(lift)) || !strings.Contains(err.Error(), string(pallet)) {
		t.Fatalf("err = %v, want equipment-required naming only %s", err, pallet)
	}
}

// the occupant's grants cover the need.
func TestClaimNext_EquipmentOn_TheOccupantSGrantsCoverTheNeed(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick")
	f.pick(t, "high", "WH1", 1, "pick", lift, pallet)
	f.grants.SignOn("s1", "a", epoch.Add(-time.Hour), lift, pallet, reachTr)
	got, err := f.claim.Execute(f.ctx, "s1", task.Pick)
	if err != nil || got.Id() != "high" || got.Status() != task.Claimed {
		t.Fatalf("claim = %v, %v; want high Claimed", got, err)
	}
}

// registered capabilities keep working untouched.
func TestClaimNext_EquipmentOn_RegisteredCapabilitiesKeepWorkingUntouched(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick", lift, pallet)
	f.pick(t, "high", "WH1", 1, "pick", lift, pallet)
	if got, err := f.claim.Execute(f.ctx, "s1", task.Pick); err != nil || got.Id() != "high" {
		t.Fatalf("claim = %v, %v; want high", got, err)
	}
	if f.grants.Calls() != 1 {
		t.Errorf("grants reads = %d, want 1 (one per claim)", f.grants.Calls())
	}
}

// a path capability mismatch stays no-claimable-task.
func TestClaimNext_EquipmentOn_APathCapabilityMismatchStaysNoClaimableTask(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick")
	f.grants.SignOn("s1", "a", epoch.Add(-time.Hour), lift)
	f.pick(t, "haz", "WH1", 1, "pick", "hazmat", lift)
	if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrNoClaimableTask) || errors.Is(err, usecases.ErrEquipmentRequired) {
		t.Fatalf("err = %v, want no-claimable-task only", err)
	}
	if f.obs.refused != 0 {
		t.Errorf("counted %d refusals for a non-equipment failure", f.obs.refused)
	}
}

// both a missing path and a missing equipment need is no-claimable-task.
func TestClaimNext_EquipmentOn_BothAMissingPathAndAMissingEquipmentNeedIsNoClaimableTask(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick")
	f.pick(t, "both", "WH1", 1, "pick", "hazmat", lift)
	if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrNoClaimableTask) {
		t.Fatalf("err = %v, want no-claimable-task (it failed on more than equipment)", err)
	}
}

// an equipment-gated task never hides claimable work behind it.
func TestClaimNext_EquipmentOn_AnEquipmentGatedTaskNeverHidesClaimableWorkBehindIt(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick")
	f.pick(t, "high", "WH1", 1, "pick", lift)
	f.pick(t, "plain", "WH1", 2, "pick")
	got, err := f.claim.Execute(f.ctx, "s1", task.Pick)
	if err != nil || got.Id() != "plain" {
		t.Fatalf("claim = %v, %v; want plain", got, err)
	}
	if f.obs.refused != 0 {
		t.Errorf("a claim that succeeded counted %d refusals", f.obs.refused)
	}
}

// the detail names the earliest candidate.
func TestClaimNext_EquipmentOn_TheDetailNamesTheEarliestCandidate(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick")
	f.pick(t, "late", "WH1", 30, "pick", pallet)
	f.pick(t, "early", "WH1", 10, "pick", lift)
	_, err := f.claim.Execute(f.ctx, "s1", task.Pick)
	if !errors.Is(err, usecases.ErrEquipmentRequired) || !strings.Contains(err.Error(), string(lift)) || strings.Contains(err.Error(), string(pallet)) {
		t.Fatalf("err = %v, want the early task's need %s only", err, lift)
	}
}

// an unequipped claimer is NOT refused for work that needs no equipment.
func TestClaimNext_EquipmentOn_AnUnequippedClaimerIsNotRefusedForWorkThatNeedsNoEquipment(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick")
	f.pick(t, "plain", "WH1", 1, "pick")
	if got, err := f.claim.Execute(f.ctx, "s1", task.Pick); err != nil || got.Id() != "plain" {
		t.Fatalf("claim = %v, %v; want plain", got, err)
	}
}

// A refusal is RETRYABLE: nothing is committed, so the same call after the
// sign-on event lands claims the task.
func TestClaimNext_EquipmentRefusalClearsWhenTheGrantArrives(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick")
	f.pick(t, "high", "WH1", 1, "pick", lift)
	if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrEquipmentRequired) {
		t.Fatalf("first: %v, want equipment-required", err)
	}
	f.grants.SignOn("s1", "a", epoch, lift)
	if got, err := f.claim.Execute(f.ctx, "s1", task.Pick); err != nil || got.Id() != "high" {
		t.Fatalf("after sign-on: %v, %v; want high", got, err)
	}
}

// The safety property: grants belong to the person at the station. A
// session left open by A grants nothing to B who checks into the same
// station, and a sign-off takes the grants away.
func TestClaimNext_GrantsFollowTheOccupant(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick")
	f.pick(t, "high", "WH1", 1, "pick", lift)
	f.grants.SignOn("s1", "a", epoch.Add(-time.Hour), lift)

	// B takes over the station; A's session was never closed.
	f.station(t, "b", "pick")
	if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrEquipmentRequired) {
		t.Fatalf("B inherited A's truck: err = %v", err)
	}
	// A is back (their own session still stands) and claims.
	f.station(t, "a", "pick")
	if got, err := f.claim.Execute(f.ctx, "s1", task.Pick); err != nil || got.Id() != "high" {
		t.Fatalf("A: %v, %v; want high", got, err)
	}
}

func TestClaimNext_SignedOffGrantsAreGone(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick")
	f.pick(t, "high", "WH1", 1, "pick", lift)
	f.grants.SignOn("s1", "a", epoch.Add(-time.Hour), lift)
	f.grants.SignOff("s1", "a", epoch.Add(-time.Minute))
	if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrEquipmentRequired) {
		t.Fatalf("err = %v, want equipment-required after sign-off", err)
	}
}

// Nobody is checked in (the check-in rule off): there is no occupant to
// hold grants, so the port is not asked and the claim runs on the registered
// capabilities.
func TestClaimNext_NoOccupantMeansNoGrantsRead(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "", "pick")
	f.pick(t, "high", "WH1", 1, "pick", lift)
	if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrEquipmentRequired) {
		t.Fatalf("err = %v, want equipment-required", err)
	}
	if f.grants.Calls() != 0 {
		t.Fatalf("grants reads = %d for a station nobody occupies, want 0", f.grants.Calls())
	}
}

// A grants copy outage must not block legacy work: closed for equipment
// work, open for everything else (the creation path differs on purpose).
func TestClaimNext_GrantsReadErrorFailsClosedForEquipmentOnly(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick")
	f.grants.FailWith(errors.New("copy unavailable"))
	f.pick(t, "high", "WH1", 1, "pick", lift)

	if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrEquipmentRequired) {
		t.Fatalf("err = %v, want equipment-required while the copy is down", err)
	}
	f.pick(t, "plain", "WH1", 2, "pick")
	if got, err := f.claim.Execute(f.ctx, "s1", task.Pick); err != nil || got.Id() != "plain" {
		t.Fatalf("legacy work blocked by the outage: %v, %v", got, err)
	}
	if f.obs.readFailed != 2 {
		t.Errorf("read failures counted = %d, want 2", f.obs.readFailed)
	}
}

// Site gate: a task outside EQUIPMENT_REQUIREMENTS_SITES, or at no
// determinable site, is not subject: legacy answer, no equipment-required.
func TestClaimNext_SiteAllowList(t *testing.T) {
	cases := []struct {
		name  string
		sites []string
		site  string
		want  error
	}{
		{"empty list means every site", nil, "WH1", usecases.ErrEquipmentRequired},
		{"listed site", []string{"WH2", "WH1"}, "WH1", usecases.ErrEquipmentRequired},
		{"unlisted site is legacy", []string{"WH2"}, "WH1", usecases.ErrNoClaimableTask},
		{"site match is case-sensitive", []string{"wh1"}, "WH1", usecases.ErrNoClaimableTask},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newEquipFixture(usecases.EquipmentOn, tc.sites...)
			f.station(t, "a", "pick")
			f.pick(t, "high", tc.site, 1, "pick", lift)
			if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestClaimNext_TaskWithoutASiteIsNeverSubject(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.station(t, "a", "pick")
	tk := task.New("nosite", task.Pick, shared.NewCPT(epoch.Add(time.Minute)), "o", shared.NewCapabilitySet("pick", lift), false, false)
	_ = f.h.tasks.Save(f.ctx, tk)
	if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrNoClaimableTask) || errors.Is(err, usecases.ErrEquipmentRequired) {
		t.Fatalf("err = %v, want legacy no-claimable-task", err)
	}
}

// A site that is not subject keeps the legacy match even when the occupant
// holds grants: its needs are matched on the registered capabilities only.
func TestClaimNext_GrantsDoNotApplyOutsideTheAllowList(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn, "WH2")
	f.station(t, "a", "pick")
	f.grants.SignOn("s1", "a", epoch.Add(-time.Hour), lift)
	f.pick(t, "high", "WH1", 1, "pick", lift)
	if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrNoClaimableTask) {
		t.Fatalf("err = %v, want no-claimable-task (WH1 is not under the policy)", err)
	}
}

// Shadow computes and records what `on` would do and answers exactly as
// off does: no refusal, no claim made possible by a grant.
func TestClaimNext_EquipmentShadowNeverRefuses(t *testing.T) {
	t.Run("would refuse is counted, answer unchanged", func(t *testing.T) {
		f := newEquipFixture(usecases.EquipmentShadow)
		f.station(t, "a", "pick")
		f.pick(t, "high", "WH1", 1, "pick", lift)
		published := len(f.h.publisher.Events())
		_, err := f.claim.Execute(f.ctx, "s1", task.Pick)
		assertRefusedClaim(t, f.h, "high", published, err, usecases.ErrNoClaimableTask)
		if errors.Is(err, usecases.ErrEquipmentRequired) {
			t.Fatal("shadow refused")
		}
		if f.obs.would != 1 || f.obs.refused != 0 {
			t.Errorf("would = %d refused = %d, want 1 and 0", f.obs.would, f.obs.refused)
		}
	})
	t.Run("covered by the occupant's grants is not a would-refuse, and is not claimed either", func(t *testing.T) {
		f := newEquipFixture(usecases.EquipmentShadow)
		f.station(t, "a", "pick")
		f.grants.SignOn("s1", "a", epoch.Add(-time.Hour), lift)
		f.pick(t, "high", "WH1", 1, "pick", lift)
		if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrNoClaimableTask) {
			t.Fatalf("err = %v, want legacy no-claimable-task", err)
		}
		if f.obs.would != 0 {
			t.Errorf("would = %d, want 0", f.obs.would)
		}
	})
	t.Run("a claim that succeeds reads no grants", func(t *testing.T) {
		f := newEquipFixture(usecases.EquipmentShadow)
		f.station(t, "a", "pick")
		f.pick(t, "plain", "WH1", 1, "pick")
		if got, err := f.claim.Execute(f.ctx, "s1", task.Pick); err != nil || got.Id() != "plain" {
			t.Fatalf("claim = %v, %v", got, err)
		}
		if f.grants.Calls() != 0 {
			t.Errorf("grants reads = %d, want 0", f.grants.Calls())
		}
	})
	t.Run("a failed read is counted and not a would-refuse", func(t *testing.T) {
		f := newEquipFixture(usecases.EquipmentShadow)
		f.station(t, "a", "pick")
		f.grants.FailWith(errors.New("down"))
		f.pick(t, "high", "WH1", 1, "pick", lift)
		if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrNoClaimableTask) {
			t.Fatalf("err = %v", err)
		}
		if f.obs.readFailed != 1 {
			t.Errorf("read failures = %d, want 1", f.obs.readFailed)
		}
	})
}

// A nil observer and a nil grants port are valid wiring (nothing recorded;
// no grants means the registered set only).
func TestClaimNext_EquipmentNilObserverAndPort(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn)
	f.claim.Equipment.Observer = nil
	f.claim.Equipment.Grants = nil
	f.station(t, "a", "pick")
	f.pick(t, "high", "WH1", 1, "pick", lift)
	if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrEquipmentRequired) {
		t.Fatalf("err = %v, want equipment-required", err)
	}
	f.claim.Equipment.Policy.Mode = usecases.EquipmentShadow
	if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrNoClaimableTask) {
		t.Fatalf("shadow err = %v", err)
	}
}

// ErrEquipmentRequired is matched through errors.Is whatever the detail.
func TestEquipmentRequiredErrorWrapsTheSentinel(t *testing.T) {
	err := error(&usecases.EquipmentRequiredError{Missing: []string{"access:LIFT_HIGH", "hu:pallet"}})
	if !errors.Is(err, usecases.ErrEquipmentRequired) {
		t.Fatal("typed error does not match the sentinel")
	}
	if got := err.Error(); !strings.HasSuffix(got, "access:LIFT_HIGH, hu:pallet") {
		t.Fatalf("detail %q, want the needs joined", got)
	}
}

func TestFormWorkBatch_EquipmentOn(t *testing.T) {
	now := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	newForm := func(t *testing.T, seeds []pickSeed, hint *ports.InterleavingHint) (*batchFixture, *usecases.FormWorkBatch, *memory.EquipmentGrants) {
		fx := newBatchFixture(t, now, seeds)
		g := memory.NewEquipmentGrants()
		eq := usecases.EquipmentClaims{Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn}, Grants: g}
		form := fx.wired(fakeHintLookup{hint: hint})
		form.Equipment = eq
		fx.claim.Equipment = eq
		st, _ := fx.stations.FindById(fx.ctx, "s-1")
		_ = st.CheckIn("worker-1")
		_ = fx.stations.Save(fx.ctx, st)
		return fx, form, g
	}
	seeds := []pickSeed{{id: "a", cpt: now.Add(time.Hour), sku: "SKU-1", fromBin: "WH1-A-01-01-01-06-01", caps: []string{"pick", "access:LIFT_HIGH"}}}

	t.Run("anchor needing uncovered equipment is refused with equipment-required", func(t *testing.T) {
		fx, form, _ := newForm(t, seeds, nil)
		if _, err := form.Execute(fx.ctx, "s-1"); !errors.Is(err, usecases.ErrEquipmentRequired) {
			t.Fatalf("err = %v, want equipment-required", err)
		}
		if tk, _ := fx.tasks.FindById(fx.ctx, "a"); tk.Status() != task.Pending {
			t.Fatalf("anchor %s after a refused walk", tk.Status())
		}
	})
	t.Run("the same anchor is formed once the occupant holds the grant, and it is ClaimNext's task", func(t *testing.T) {
		fx, form, g := newForm(t, seeds, nil)
		g.SignOn("s-1", "worker-1", now.Add(-time.Hour), "access:LIFT_HIGH")
		out, err := form.Execute(fx.ctx, "s-1")
		if err != nil || out.AnchorTaskId != "a" {
			t.Fatalf("form = %+v, %v; want anchor a", out, err)
		}
		cfx, _, cg := newForm(t, seeds, nil)
		cg.SignOn("s-1", "worker-1", now.Add(-time.Hour), "access:LIFT_HIGH")
		cfx.claim.Equipment.Grants = cg
		claimed, err := cfx.claim.Execute(cfx.ctx, "s-1", task.Pick)
		if err != nil || claimed.Id() != out.AnchorTaskId {
			t.Fatalf("claim = %v, %v; want the formed anchor", claimed, err)
		}
	})
	t.Run("a hinted companion the grants do not cover is skipped, not an error", func(t *testing.T) {
		both := []pickSeed{
			{id: "a", cpt: now.Add(time.Hour), sku: "SKU-1", fromBin: "WH1-A-01-01-01-01-01", caps: []string{"pick"}},
			{id: "b", cpt: now.Add(time.Hour), sku: "SKU-2", fromBin: "WH1-A-01-01-01-06-01", caps: []string{"pick", "access:LIFT_HIGH"}},
		}
		fx, form, _ := newForm(t, both, hintFor("s-1", now, "a", "b"))
		out, err := form.Execute(fx.ctx, "s-1")
		if err != nil || out.Batch == nil || len(out.Batch.Members()) != 1 {
			t.Fatalf("form = %+v, %v; want a walk of the anchor alone", out, err)
		}
		if tk, _ := fx.tasks.FindById(fx.ctx, "b"); tk.Status() != task.Pending {
			t.Fatalf("uncovered companion is %s, want Pending", tk.Status())
		}
	})
	t.Run("a hinted companion the grants cover joins the walk", func(t *testing.T) {
		both := []pickSeed{
			{id: "a", cpt: now.Add(time.Hour), sku: "SKU-1", fromBin: "WH1-A-01-01-01-01-01", caps: []string{"pick"}},
			{id: "b", cpt: now.Add(time.Hour), sku: "SKU-2", fromBin: "WH1-A-01-01-01-06-01", caps: []string{"pick", "access:LIFT_HIGH"}},
		}
		fx, form, g := newForm(t, both, hintFor("s-1", now, "a", "b"))
		g.SignOn("s-1", "worker-1", now.Add(-time.Hour), "access:LIFT_HIGH")
		out, err := form.Execute(fx.ctx, "s-1")
		if err != nil || out.Batch == nil || len(out.Batch.Members()) != 2 {
			t.Fatalf("form = %+v, %v; want a walk of two", out, err)
		}
	})
}

// A task with no pick plan site takes its site from the first location of
// its work: a REPLENISH from a reserve bin at WH1 is subject, and its type
// is what the refusal counter is labelled with.
func TestClaimNext_EquipmentSiteComesFromTheLocationsOfTheWork(t *testing.T) {
	f := newEquipFixture(usecases.EquipmentOn, "WH1")
	f.station(t, "a", "pick")
	move, err := task.NewReplenishmentMove("req-1", "SKU-1", "WH1-RSV-A-01-01-06-01", "WH1-FWD-A-01-01-01-01", 24, "NORMAL")
	if err != nil {
		t.Fatalf("move: %v", err)
	}
	tk := task.NewReplenishmentTask("rep-1", shared.NewCPT(epoch.Add(time.Minute)), "o-rep", shared.NewCapabilitySet("pick", lift), move)
	if err := f.h.tasks.Save(f.ctx, tk); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if _, err := f.claim.Execute(f.ctx, "s1", task.Replenish); !errors.Is(err, usecases.ErrEquipmentRequired) {
		t.Fatalf("err = %v, want equipment-required", err)
	}
	if len(f.obs.refusedTypes) != 1 || f.obs.refusedTypes[0] != task.Replenish {
		t.Fatalf("refusal types = %v, want [REPLENISH]", f.obs.refusedTypes)
	}
}

// A pick plan with no site falls back to its pick face's site; a bin that is
// not a location code has none, so the task is legacy.
func TestClaimNext_EquipmentPickFaceFallbackAndMalformedBin(t *testing.T) {
	cases := []struct {
		name string
		bin  string
		want error
	}{
		{"well-formed pick face", "WH1-A-01-01-01-06-01", usecases.ErrEquipmentRequired},
		{"not a location code", "A-01", usecases.ErrNoClaimableTask},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newEquipFixture(usecases.EquipmentOn, "WH1")
			f.station(t, "a", "pick")
			plan, err := task.NewPickPlan("SKU-1", 1, "EACH", "", tc.bin)
			if err != nil {
				t.Fatalf("plan: %v", err)
			}
			tk := task.New("p", task.Pick, shared.NewCPT(epoch.Add(time.Minute)), "o", shared.NewCapabilitySet("pick", lift), false, false).WithPickPlan(&plan, 0)
			_ = f.h.tasks.Save(f.ctx, tk)
			if _, err := f.claim.Execute(f.ctx, "s1", task.Pick); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}
