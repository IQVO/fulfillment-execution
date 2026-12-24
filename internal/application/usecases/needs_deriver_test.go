package usecases_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/layoutcopy"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/equipmentneed"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

const (
	highAisle = "WH1-STOR-AMB-A07"
	locL06    = "WH1-STOR-AMB-A07-03-06-B" // level 06 of A07
	locL01    = "WH1-STOR-AMB-A07-03-01-A" // level 01 of A07
	locL03    = "WH1-STOR-AMB-A07-03-03-A" // level 03 of A07
	locL01b   = "WH1-STOR-AMB-A07-04-01-A" // another level 01 slot of A07
	locOther  = "WH1-STOR-AMB-A08-01-01-A" // an aisle nobody declared
	locWH2L06 = "WH2-STOR-AMB-A07-03-06-B" // the same shape at another site
)

// panicLookups fails the test run loudly when any copy is read: the proof
// that a path which must not read the layout copy does not.
type panicLookups struct{}

func (panicLookups) AccessProfileOf(context.Context, string) (equipmentneed.AisleProfile, bool, error) {
	panic("the aisle access copy was read")
}

func (panicLookups) HandlingUnitOf(context.Context, string) (string, bool, error) {
	panic("the slot handling-unit copy was read")
}

// countingLayout wraps the in-memory copy and records every read.
type countingLayout struct {
	store                 *layoutcopy.MemoryStore
	aisleErr, slotErr     error
	aisleReads, slotReads []string
}

func newCountingLayout() *countingLayout { return &countingLayout{store: layoutcopy.NewMemoryStore()} }

func (c *countingLayout) AccessProfileOf(ctx context.Context, aisleId string) (equipmentneed.AisleProfile, bool, error) {
	c.aisleReads = append(c.aisleReads, aisleId)
	if c.aisleErr != nil {
		return equipmentneed.AisleProfile{}, false, c.aisleErr
	}
	return c.store.AccessProfileOf(ctx, aisleId)
}

func (c *countingLayout) HandlingUnitOf(ctx context.Context, code string) (string, bool, error) {
	c.slotReads = append(c.slotReads, code)
	if c.slotErr != nil {
		return "", false, c.slotErr
	}
	return c.store.HandlingUnitOf(ctx, code)
}

func (c *countingLayout) declare(t tb, aisle, class string, levels map[string]string) {
	t.Helper()
	_, err := c.store.ReplaceAisleAccess(context.Background(), ports.AisleAccessRecord{
		AisleId: aisle, SiteCode: "WH1", AccessClass: class, LevelAccess: levels, DeclaredAt: epoch,
	})
	if err != nil {
		t.Fatalf("declare %s: %v", aisle, err)
	}
}

func (c *countingLayout) slot(t tb, code, unit string) {
	t.Helper()
	if _, err := c.store.SetSlotHandlingUnit(context.Background(), ports.SlotHandlingUnitRecord{LocationCode: code, HandlingUnit: unit, At: epoch}); err != nil {
		t.Fatalf("slot %s: %v", code, err)
	}
}

// highBayLayout is aisle A07 with level 06 reached by a high lift and level
// 03 by a step, plus a pallet slot at level 06 and a case slot at level 01.
func highBayLayout(t tb) *countingLayout {
	t.Helper()
	l := newCountingLayout()
	l.declare(t, highAisle, "", map[string]string{"06": "LIFT_HIGH", "03": "STEP"})
	l.slot(t, locL06, "PALLET")
	l.slot(t, locL01, "CASE")
	return l
}

type recordingNeedsObserver struct {
	derived []string // "<TYPE> <need>"
	failed  []task.Type
}

func (o *recordingNeedsObserver) NeedDerived(_ context.Context, tt task.Type, need shared.Capability) {
	o.derived = append(o.derived, string(tt)+" "+string(need))
}

func (o *recordingNeedsObserver) NeedsReadFailed(_ context.Context, tt task.Type) {
	o.failed = append(o.failed, tt)
}

var _ ports.EquipmentNeedsObserver = (*recordingNeedsObserver)(nil)

func deriver(mode usecases.EquipmentMode, l *countingLayout, obs ports.EquipmentNeedsObserver, sites ...string) *usecases.NeedsDeriver {
	return &usecases.NeedsDeriver{Policy: usecases.EquipmentPolicy{Mode: mode, Sites: sites}, Aisles: l, Slots: l, Observer: obs, Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))}
}

func newPick(t tb, site, bin string) *task.Task {
	t.Helper()
	plan, err := task.NewPickPlan("SKU-1", 1, "EACH", site, bin)
	if err != nil {
		t.Fatalf("pick plan: %v", err)
	}
	return task.New("t-pick", task.Pick, shared.NewCPT(epoch.Add(time.Hour)), "o-pick", shared.NewCapabilitySet("pick"), false, false).WithPickPlan(&plan, 0)
}

func newReplenish(t tb, from, to string) *task.Task {
	t.Helper()
	m, err := task.NewReplenishmentMove("req-1", "SKU-1", from, to, 10, "NORMAL")
	if err != nil {
		t.Fatalf("replenishment move: %v", err)
	}
	return task.NewReplenishmentTask("t-repl", shared.NewCPT(epoch.Add(time.Hour)), "o-repl", shared.NewCapabilitySet("replenish"), m)
}

func newRelocate(t tb, from, to string) *task.Task {
	t.Helper()
	m, err := task.NewRelocationMove("plan-1", 1, "Relocate", "SKU-1", from, to)
	if err != nil {
		t.Fatalf("relocation move: %v", err)
	}
	return task.NewRelocationTask("t-reloc", shared.NewCPT(epoch.Add(time.Hour)), "o-reloc", shared.NewCapabilitySet("relocate"), m)
}

func newBreakCase(t tb, loose string) *task.Task {
	t.Helper()
	b, err := task.NewCaseBreak("LPN-1", "SKU-1", loose, "pick-1")
	if err != nil {
		t.Fatalf("case break: %v", err)
	}
	return task.NewCaseBreakTask("t-break", shared.NewCPT(epoch.Add(time.Hour)), "o-break", shared.NewCapabilitySet("break"), b)
}

func plain(typ task.Type) *task.Task {
	return task.New(shared.TaskId("t-"+string(typ)), typ, shared.NewCPT(epoch.Add(time.Hour)), "o-plain", shared.NewCapabilitySet("path"), false, false)
}

func caps(tk *task.Task) []string { return tk.RequiredCapabilityNames() }

func TestNeedsDeriver_OnStampsTheNeedsPerTaskType(t *testing.T) {
	tests := []struct {
		name string
		task func(tb) *task.Task
		want []string
	}{
		{"PICK at a high level: access, never a handling unit", func(x tb) *task.Task { return newPick(x, "WH1", locL06) }, []string{"access:LIFT_HIGH", "pick"}},
		{"PICK at a floor level: nothing", func(x tb) *task.Task { return newPick(x, "WH1", locL01) }, []string{"pick"}},
		{"RELOCATE off a high pallet slot: access and pallet", func(x tb) *task.Task { return newRelocate(x, locL06, locL01) }, []string{"access:LIFT_HIGH", "hu:pallet", "relocate"}},
		{"REPLENISH from a high pallet slot to the floor: access and pallet", func(x tb) *task.Task { return newReplenish(x, locL06, locL01) }, []string{"access:LIFT_HIGH", "hu:pallet", "replenish"}},
		{"REPLENISH between floor levels: nothing", func(x tb) *task.Task { return newReplenish(x, locL01, locL01b) }, []string{"replenish"}},
		{"REPLENISH to a step level takes the step", func(x tb) *task.Task { return newReplenish(x, locL01, locL03) }, []string{"access:STEP", "replenish"}},
		{"BREAK_CASE at a high loose bin: access only", func(x tb) *task.Task { return newBreakCase(x, locL06) }, []string{"access:LIFT_HIGH", "break"}},
		{"PACK has no locations: nothing", func(tb) *task.Task { return plain(task.Pack) }, []string{"path"}},
		{"SLAM has no locations: nothing", func(tb) *task.Task { return plain(task.Slam) }, []string{"path"}},
		{"REBIN has no locations: nothing", func(tb) *task.Task { return plain(task.Rebin) }, []string{"path"}},
		{"DISPATCH has no locations: nothing", func(tb) *task.Task { return plain(task.Dispatch) }, []string{"path"}},
		{"ARRIVAL has no locations: nothing", func(tb) *task.Task { return plain(task.Arrival) }, []string{"path"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tk := tt.task(t)
			if err := deriver(usecases.EquipmentOn, highBayLayout(t), nil).Apply(context.Background(), tk); err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if got := caps(tk); !slices.Equal(got, tt.want) {
				t.Fatalf("required capabilities = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNeedsDeriver_ATypeWithNoLocationsReadsNothing(t *testing.T) {
	for _, typ := range []task.Type{task.Pack, task.Slam, task.Rebin, task.Dispatch, task.Arrival} {
		tk := plain(typ)
		d := &usecases.NeedsDeriver{Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn}, Aisles: panicLookups{}, Slots: panicLookups{}}
		if err := d.Apply(context.Background(), tk); err != nil {
			t.Fatalf("%s: %v", typ, err)
		}
		if got := caps(tk); !slices.Equal(got, []string{"path"}) {
			t.Fatalf("%s: required capabilities = %v, want the path's only", typ, got)
		}
	}
}

func TestNeedsDeriver_FloorDerivesNothingAndALevelOverrideBeatsTheDefault(t *testing.T) {
	l := newCountingLayout()
	l.declare(t, highAisle, "FLOOR", nil)
	l.declare(t, "WH1-STOR-AMB-A09", "STEP", map[string]string{"06": "LIFT_HIGH", "01": "FLOOR"})

	floor := newPick(t, "WH1", locL06)
	if err := deriver(usecases.EquipmentOn, l, nil).Apply(context.Background(), floor); err != nil {
		t.Fatalf("Apply floor: %v", err)
	}
	if got := caps(floor); !slices.Equal(got, []string{"pick"}) {
		t.Fatalf("a FLOOR aisle derives nothing, got %v", got)
	}

	for bin, want := range map[string][]string{
		"WH1-STOR-AMB-A09-02-06-A": {"access:LIFT_HIGH", "pick"}, // the level entry beats the aisle's STEP
		"WH1-STOR-AMB-A09-02-04-A": {"access:STEP", "pick"},      // no entry: the aisle's class
		"WH1-STOR-AMB-A09-02-01-A": {"pick"},                     // a FLOOR level inside a STEP aisle
	} {
		tk := newPick(t, "WH1", bin)
		if err := deriver(usecases.EquipmentOn, l, nil).Apply(context.Background(), tk); err != nil {
			t.Fatalf("Apply %s: %v", bin, err)
		}
		if got := caps(tk); !slices.Equal(got, want) {
			t.Errorf("%s: required capabilities = %v, want %v", bin, got, want)
		}
	}
}

func TestNeedsDeriver_PalletOnlyForReplenishAndRelocateOnAPalletSlot(t *testing.T) {
	l := newCountingLayout()
	l.slot(t, locL01, "EACH")
	l.slot(t, locL03, "CASE")
	l.slot(t, locL06, "PALLET")
	for name, tk := range map[string]*task.Task{
		"replenish between each and case slots": newReplenish(t, locL01, locL03),
		"relocate off a case slot":              newRelocate(t, locL03, locL01),
		"pick from a pallet slot":               newPick(t, "WH1", locL06),
		"case break at a pallet slot":           newBreakCase(t, locL06),
	} {
		if err := deriver(usecases.EquipmentOn, l, nil).Apply(context.Background(), tk); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if slices.Contains(caps(tk), "hu:pallet") {
			t.Errorf("%s: derived hu:pallet", name)
		}
	}
	for name, tk := range map[string]*task.Task{"replenish": newReplenish(t, locL06, locL01), "relocate": newRelocate(t, locL01, locL06)} {
		if err := deriver(usecases.EquipmentOn, l, nil).Apply(context.Background(), tk); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !slices.Contains(caps(tk), "hu:pallet") {
			t.Errorf("%s: on a pallet slot did not derive hu:pallet: %v", name, caps(tk))
		}
	}
}

func TestNeedsDeriver_APickNeverReadsTheSlotCopy(t *testing.T) {
	l := highBayLayout(t)
	for _, tk := range []*task.Task{newPick(t, "WH1", locL06), newBreakCase(t, locL06)} {
		if err := deriver(usecases.EquipmentOn, l, nil).Apply(context.Background(), tk); err != nil {
			t.Fatalf("Apply: %v", err)
		}
	}
	if len(l.slotReads) != 0 {
		t.Fatalf("PICK and BREAK_CASE read the slot copy: %v", l.slotReads)
	}
}

func TestNeedsDeriver_ACopyMissMeansNoRequirement(t *testing.T) {
	l := newCountingLayout() // nothing declared
	for _, tk := range []*task.Task{newPick(t, "WH1", locOther), newReplenish(t, locOther, locL01), newRelocate(t, locL06, locOther)} {
		before := caps(tk)
		if err := deriver(usecases.EquipmentOn, l, nil).Apply(context.Background(), tk); err != nil {
			t.Fatalf("a miss must not fail the creation: %v", err)
		}
		if got := caps(tk); !slices.Equal(got, before) {
			t.Fatalf("a miss changed the capabilities: %v -> %v", before, got)
		}
	}
}

func TestNeedsDeriver_AReadErrorFailsTheCreationInOn(t *testing.T) {
	boom := errors.New("copy unreadable")
	tests := []struct {
		name     string
		task     *task.Task
		aisleErr error
		slotErr  error
	}{
		{"aisle read", newPick(t, "WH1", locL06), boom, nil},
		{"slot read", newReplenish(t, locL01, locL01b), nil, boom},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := highBayLayout(t)
			l.aisleErr, l.slotErr = tt.aisleErr, tt.slotErr
			before := caps(tt.task)
			obs := &recordingNeedsObserver{}
			err := deriver(usecases.EquipmentOn, l, obs).Apply(context.Background(), tt.task)
			if !errors.Is(err, boom) {
				t.Fatalf("Apply = %v, want the read error", err)
			}
			if got := caps(tt.task); !slices.Equal(got, before) {
				t.Fatalf("a failed derivation changed the task: %v -> %v", before, got)
			}
			if len(obs.failed) != 1 || obs.failed[0] != tt.task.Type() {
				t.Fatalf("read failures counted = %v, want one for %s", obs.failed, tt.task.Type())
			}
		})
	}
}

func TestNeedsDeriver_AReadErrorInShadowIsCountedAndDoesNotFailTheCreation(t *testing.T) {
	l := highBayLayout(t)
	l.aisleErr = errors.New("copy unreadable")
	tk := newPick(t, "WH1", locL06)
	obs := &recordingNeedsObserver{}
	if err := deriver(usecases.EquipmentShadow, l, obs).Apply(context.Background(), tk); err != nil {
		t.Fatalf("shadow must never fail a creation, got %v", err)
	}
	if got := caps(tk); !slices.Equal(got, []string{"pick"}) {
		t.Fatalf("shadow stamped %v", got)
	}
	if len(obs.failed) != 1 || len(obs.derived) != 0 {
		t.Fatalf("failed %v derived %v, want one failure and nothing derived", obs.failed, obs.derived)
	}
}

func TestNeedsDeriver_ShadowCountsAndLogsButStampsNothing(t *testing.T) {
	var logs bytes.Buffer
	d := deriver(usecases.EquipmentShadow, highBayLayout(t), nil)
	d.Logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	obs := &recordingNeedsObserver{}
	d.Observer = obs

	tk := newReplenish(t, locL06, locL01)
	if err := d.Apply(context.Background(), tk); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if got := caps(tk); !slices.Equal(got, []string{"replenish"}) {
		t.Fatalf("shadow stamped %v, want the path's capability only", got)
	}
	want := []string{"REPLENISH access:LIFT_HIGH", "REPLENISH hu:pallet"}
	if !slices.Equal(obs.derived, want) {
		t.Fatalf("counted %v, want %v", obs.derived, want)
	}
	out := logs.String()
	for _, frag := range []string{"level=DEBUG", "equipment needs derived (shadow)", "t-repl", "access:LIFT_HIGH", "hu:pallet"} {
		if !strings.Contains(out, frag) {
			t.Errorf("DEBUG log lacks %q: %s", frag, out)
		}
	}

	// A shadow derivation with nothing derived counts and logs nothing.
	obs.derived, logs = nil, bytes.Buffer{}
	if err := d.Apply(context.Background(), newPick(t, "WH1", locL01)); err != nil {
		t.Fatalf("Apply floor: %v", err)
	}
	if len(obs.derived) != 0 || logs.Len() != 0 {
		t.Fatalf("nothing derived but counted %v / logged %q", obs.derived, logs.String())
	}
}

func TestNeedsDeriver_OffAndNilReadNothing(t *testing.T) {
	var nilDeriver *usecases.NeedsDeriver
	deriverOff := func(mode usecases.EquipmentMode) *usecases.NeedsDeriver {
		return &usecases.NeedsDeriver{Policy: usecases.EquipmentPolicy{Mode: mode}, Aisles: panicLookups{}, Slots: panicLookups{}, Observer: &recordingNeedsObserver{}}
	}
	for name, d := range map[string]*usecases.NeedsDeriver{"nil": nilDeriver, "off": deriverOff(usecases.EquipmentOff), "zero mode": deriverOff("")} {
		for _, tk := range []*task.Task{newPick(t, "WH1", locL06), newReplenish(t, locL06, locL01), newRelocate(t, locL06, locL01), newBreakCase(t, locL06)} {
			before := caps(tk)
			if err := d.Apply(context.Background(), tk); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if got := caps(tk); !slices.Equal(got, before) {
				t.Fatalf("%s changed the capabilities: %v -> %v", name, before, got)
			}
		}
	}
}

func TestNeedsDeriver_TheSiteGate(t *testing.T) {
	const cell = "WH1-STOR-AMB-A07-03-06-B"
	tests := []struct {
		name      string
		sites     []string
		task      *task.Task
		wantReads bool
		want      []string
	}{
		{"empty list means every site", nil, newPick(t, "WH1", cell), true, []string{"access:LIFT_HIGH", "pick"}},
		{"a listed site", []string{"WH2", "WH1"}, newPick(t, "WH1", cell), true, []string{"access:LIFT_HIGH", "pick"}},
		{"an unlisted site is not subject and reads nothing", []string{"WH2"}, newPick(t, "WH1", cell), false, []string{"pick"}},
		{"the site is case-sensitive", []string{"wh1"}, newPick(t, "WH1", cell), false, []string{"pick"}},
		{"a move's site is its first location's", []string{"WH2"}, newReplenish(t, locWH2L06, locL01), true, []string{"access:LIFT_HIGH", "replenish"}},
		{"a task with no determinable site is never derived", nil, newReplenish(t, "FWD-A", "RSV-1"), false, []string{"replenish"}},
		{"a task with no determinable site is never derived under a list", []string{"WH1"}, newReplenish(t, "FWD-A", "RSV-1"), false, []string{"replenish"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := highBayLayout(t)
			// WH2's cell resolves through its own aisle id, so declare it too.
			l.declare(t, "WH2-STOR-AMB-A07", "", map[string]string{"06": "LIFT_HIGH"})
			if err := deriver(usecases.EquipmentOn, l, nil, tt.sites...).Apply(context.Background(), tt.task); err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if got := caps(tt.task); !slices.Equal(got, tt.want) {
				t.Fatalf("required capabilities = %v, want %v", got, tt.want)
			}
			if reads := len(l.aisleReads) > 0; reads != tt.wantReads {
				t.Fatalf("read the copy = %v (%v), want %v", reads, l.aisleReads, tt.wantReads)
			}
		})
	}
}

func TestNeedsDeriver_ShadowHonoursTheSiteGateToo(t *testing.T) {
	obs := &recordingNeedsObserver{}
	if err := deriver(usecases.EquipmentShadow, highBayLayout(t), obs, "WH2").Apply(context.Background(), newPick(t, "WH1", locL06)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(obs.derived) != 0 {
		t.Fatalf("an unlisted site was counted: %v", obs.derived)
	}
}

func TestNeedsDeriver_EachCopyIsReadOncePerAisleAndSlot(t *testing.T) {
	l := highBayLayout(t)
	if err := deriver(usecases.EquipmentOn, l, nil).Apply(context.Background(), newReplenish(t, locL06, locL01)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !slices.Equal(l.aisleReads, []string{highAisle}) {
		t.Fatalf("aisle reads = %v, want one for %s", l.aisleReads, highAisle)
	}
	if len(l.slotReads) != 2 {
		t.Fatalf("slot reads = %v, want the two bins", l.slotReads)
	}
}

func TestNeedsDeriver_AnActivePolicyWithoutAPortIsAWiringError(t *testing.T) {
	d := &usecases.NeedsDeriver{Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn}}
	err := d.Apply(context.Background(), newPick(t, "WH1", locL06))
	if !errors.Is(err, usecases.ErrNeedsDeriverNotWired) {
		t.Fatalf("Apply = %v, want ErrNeedsDeriverNotWired", err)
	}
	// ...but a task with nothing to derive never needs the ports.
	if err := d.Apply(context.Background(), plain(task.Pack)); err != nil {
		t.Fatalf("a PACK task needs no copy: %v", err)
	}
	// A deriver missing only its slot port is as unsafe as one with none.
	d = &usecases.NeedsDeriver{Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentShadow}, Aisles: newCountingLayout()}
	if err := d.Apply(context.Background(), newPick(t, "WH1", locL06)); !errors.Is(err, usecases.ErrNeedsDeriverNotWired) {
		t.Fatalf("Apply = %v, want ErrNeedsDeriverNotWired", err)
	}
}

func TestNeedsDeriver_ATaskThatLeftPendingKeepsItsNeeds(t *testing.T) {
	tk := newPick(t, "WH1", locL06)
	if err := tk.Claim("st-1", shared.NewCapabilitySet("pick"), epoch, time.Minute); err != nil {
		t.Fatalf("claim: %v", err)
	}
	err := deriver(usecases.EquipmentOn, highBayLayout(t), nil).Apply(context.Background(), tk)
	if !errors.Is(err, task.ErrNeedsFrozen) {
		t.Fatalf("Apply on a claimed task = %v, want ErrNeedsFrozen", err)
	}
}

func TestNeedsDeriver_ThePathCapabilitiesSurvive(t *testing.T) {
	tk := newReplenish(t, locL06, locL01)
	if err := deriver(usecases.EquipmentOn, highBayLayout(t), nil).Apply(context.Background(), tk); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !tk.RequiredCapabilities().HasAll(shared.NewCapabilitySet("replenish")) {
		t.Fatalf("path capability lost: %v", caps(tk))
	}
}
