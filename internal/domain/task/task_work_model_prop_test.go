package task_test

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

var (
	wmStations = []shared.StationId{"s1", "s2", "s3"}
	wmCaps     = []shared.Capability{"pick", "pack", "hazmat"}
	wmKinds    = []string{"PICK", "PICK_EACH", "PICK_CASE", "PACK", "RELOCATE", "ASSIGN", "VACATE", "REPLENISH", "BREAK_CASE"}
)

const wmUnitsPerCase = 6

// workModel is the oracle of one Task's work lifecycle: the lease (status, owner, expiry, with
// its own clock), the claim and work-start instants, and the type-specific progress (eaches
// picked against a pick plan, the recorded relocation / replenishment result). It is advanced by
// the documented rules alone (AGENTS.md, ADR 0038/0047/0050/0054/0064), never by asking the task.
type workModel struct {
	tk       *task.Task
	kind     string
	required []shared.Capability
	cpt      time.Time
	clock    time.Time

	status    task.Status
	owner     shared.StationId
	expiry    time.Time
	claimedAt *time.Time
	startedAt *time.Time

	planQty   int
	planUnit  task.PickUnit
	picked    int
	planFrom  string // relocation / replenishment planned bins
	planTo    string
	result    *task.RelocationResult
	repResult *task.ReplenishmentResult
}

func (m *workModel) state() string { return m.kind + ":" + string(m.status) }

func (m *workModel) active() bool { return m.status == task.Claimed && m.clock.Before(m.expiry) }

func (m *workModel) free() { m.status, m.owner = task.Pending, "" }

func (m *workModel) tick(t *rapid.T) time.Time {
	m.clock = m.clock.Add(time.Duration(rapid.Int64Range(0, 90).Draw(t, "tickSec")) * time.Second)
	return m.clock
}

func (m *workModel) station(t *rapid.T) shared.StationId {
	return rapid.SampledFrom(wmStations).Draw(t, "station")
}

func (m *workModel) expect(t *rapid.T, op string, got, want error) {
	switch {
	case want != nil && !errors.Is(got, want):
		t.Fatalf("%s on %s (owner %q, expiry %s, now %s): got %v, want %v", op, m.state(), m.owner, m.expiry.Format(time.TimeOnly), m.clock.Format(time.TimeOnly), got, want)
	case want == nil && got != nil:
		t.Fatalf("%s on %s (owner %q): unexpected %v", op, m.state(), m.owner, got)
	}
}

// completable is the claim rule shared by every completion: an expired lease frees the task
// (even though the call then fails) and only the owner of a live lease may complete.
func (m *workModel) completable(st shared.StationId) error {
	switch {
	case m.status == task.Completed:
		return task.ErrAlreadyCompleted
	case m.status != task.Claimed:
		return task.ErrNotClaimed
	case !m.active():
		m.free()
		return task.ErrNotClaimed
	case st != m.owner:
		return task.ErrNotOwner
	}
	return nil
}

// heldBy is VerifyHeldBy's rule: read-only, so an expired lease is reported, never freed.
func (m *workModel) heldBy(st shared.StationId) error {
	switch {
	case !m.active():
		return task.ErrNotClaimed
	case st != m.owner:
		return task.ErrNotOwner
	}
	return nil
}

func (m *workModel) finish() { m.status, m.owner = task.Completed, "" }

func (m *workModel) isRelocation() bool {
	return m.kind == "RELOCATE" || m.kind == "ASSIGN" || m.kind == "VACATE"
}

func (m *workModel) hasCaps(caps []shared.Capability) bool {
	for _, r := range m.required {
		found := false
		for _, c := range caps {
			found = found || c == r
		}
		if !found {
			return false
		}
	}
	return true
}

func (m *workModel) doClaim(t *rapid.T, st shared.StationId, caps []shared.Capability, dur time.Duration) {
	now := m.clock
	err := m.tk.Claim(st, shared.NewCapabilitySet(caps...), now, dur)
	if m.status == task.Claimed && !m.active() {
		m.free()
	}
	switch {
	case m.status == task.Completed:
		m.expect(t, "claim", err, task.ErrAlreadyCompleted)
	case m.status == task.Claimed:
		m.expect(t, "claim", err, task.ErrAlreadyClaimed)
	case !m.hasCaps(caps):
		m.expect(t, "claim", err, task.ErrCapabilityMismatch)
	default:
		m.expect(t, "claim", err, nil)
		at := now
		m.status, m.owner, m.expiry, m.claimedAt = task.Claimed, st, now.Add(dur), &at
	}
}

func (m *workModel) claim(t *rapid.T) {
	st := m.station(t)
	caps := rapid.SliceOfNDistinct(rapid.SampledFrom(wmCaps), 0, 3, func(c shared.Capability) string { return string(c) }).Draw(t, "caps")
	dur := time.Duration(rapid.Int64Range(1, 120).Draw(t, "leaseSec")) * time.Second
	m.tick(t)
	m.doClaim(t, st, caps, dur)
}

func (m *workModel) renew(t *rapid.T) {
	st := m.station(t)
	dur := time.Duration(rapid.Int64Range(1, 120).Draw(t, "leaseSec")) * time.Second
	now := m.tick(t)
	err := m.tk.RenewLease(st, now, dur)
	want := m.completable(st)
	m.expect(t, "renew", err, want)
	if want == nil {
		m.expiry = now.Add(dur)
	}
}

// predictComplete is Complete's refusal table after the claim rule: confirmed work types must
// use their own command, and a pick plan must be scanned to its exact quantity.
func (m *workModel) predictComplete(st shared.StationId) error {
	if err := m.completable(st); err != nil {
		return err
	}
	switch {
	case m.isRelocation():
		return task.ErrRelocationConfirmationRequired
	case m.kind == "REPLENISH":
		return task.ErrReplenishmentConfirmationRequired
	case m.kind == "BREAK_CASE":
		return task.ErrCaseBreakCompletionRequired
	case m.planQty > 0 && m.picked != m.planQty:
		return task.ErrPickIncomplete
	}
	return nil
}

func (m *workModel) complete(t *rapid.T) {
	st := m.station(t)
	now := m.tick(t)
	err := m.tk.Complete(st, now)
	want := m.predictComplete(st)
	m.expect(t, "complete", err, want)
	if want == nil {
		m.finish()
	}
}

func (m *workModel) verify(t *rapid.T) {
	st := m.station(t)
	now := m.tick(t)
	m.expect(t, "verify", m.tk.VerifyHeldBy(st, now), m.heldBy(st))
}

func (m *workModel) sweep(t *rapid.T) {
	now := m.tick(t)
	freed := m.tk.ExpireLeaseIfDue(now)
	want := m.status == task.Claimed && !m.active()
	if freed != want {
		t.Fatalf("ExpireLeaseIfDue = %v, want %v (%s)", freed, want, m.state())
	}
	if want {
		m.free()
	}
}

// startWork is write-once: a second start never moves the clock.
func (m *workModel) startWork(t *rapid.T) {
	now := m.tick(t)
	m.tk.StartWork(now)
	if m.startedAt == nil {
		at := now
		m.startedAt = &at
	}
}

// confirmation draws a quantity (0 and negatives refused) and, per bin, nothing, the planned
// bin with padding, the other bin or an unrelated one.
func (m *workModel) confirmation(t *rapid.T) task.RelocationConfirmation {
	bin := func(label, planned string) string {
		return rapid.SampledFrom([]string{"", " " + planned + " ", planned, m.planFrom, m.planTo, "Z-99"}).Draw(t, label)
	}
	return task.RelocationConfirmation{
		Quantity: rapid.SampledFrom([]int{-1, 0, 1, 7}).Draw(t, "qty"),
		FromBin:  bin("from", m.planFrom), ToBin: bin("to", m.planTo),
	}
}

// resolvedBin: a planned bin wins and a scan must match it; a bin the move left open must be
// scanned. ok=false is a refused confirmation.
func resolvedBin(planned, scanned string) (string, bool) {
	scanned = strings.TrimSpace(scanned)
	switch {
	case planned == "" && scanned == "":
		return "", false
	case planned == "":
		return scanned, true
	case scanned != "" && scanned != planned:
		return "", false
	}
	return planned, true
}

func (m *workModel) predictRelocation(st shared.StationId, c task.RelocationConfirmation) (*task.RelocationResult, error) {
	if err := m.completable(st); err != nil {
		return nil, err
	}
	if !m.isRelocation() {
		return nil, task.ErrNotRelocationTask
	}
	from, okFrom := resolvedBin(m.planFrom, c.FromBin)
	to, okTo := resolvedBin(m.planTo, c.ToBin)
	if c.Quantity < 1 || !okFrom || !okTo || from == to {
		return nil, task.ErrInvalidRelocationConfirmation
	}
	return &task.RelocationResult{Quantity: c.Quantity, FromBin: from, ToBin: to}, nil
}

func (m *workModel) completeRelocation(t *rapid.T) {
	st, c := m.station(t), m.confirmation(t)
	now := m.tick(t)
	err := m.tk.CompleteRelocation(st, now, c)
	res, want := m.predictRelocation(st, c)
	m.expect(t, fmt.Sprintf("complete-relocation %+v", c), err, want)
	if want == nil {
		m.result = res
		m.finish()
	}
}

func (m *workModel) predictReplenishment(st shared.StationId, c task.RelocationConfirmation) (*task.ReplenishmentResult, error) {
	if err := m.completable(st); err != nil {
		return nil, err
	}
	if m.kind != "REPLENISH" {
		return nil, task.ErrNotRelocationTask
	}
	from, to := strings.TrimSpace(c.FromBin), strings.TrimSpace(c.ToBin)
	if c.Quantity < 1 || (from != "" && from != m.planFrom) || (to != "" && to != m.planTo) {
		return nil, task.ErrInvalidReplenishmentConfirmation
	}
	return &task.ReplenishmentResult{Quantity: c.Quantity, FromBin: m.planFrom, ToBin: m.planTo}, nil
}

func (m *workModel) completeReplenishment(t *rapid.T) {
	st, c := m.station(t), m.confirmation(t)
	now := m.tick(t)
	err := m.tk.CompleteReplenishment(st, now, c)
	res, want := m.predictReplenishment(st, c)
	m.expect(t, fmt.Sprintf("complete-replenishment %+v", c), err, want)
	if want == nil {
		m.repResult = res
		m.finish()
	}
}

// predictScan is ConfirmPickScan's refusal table; it returns the eaches a legal scan adds.
func (m *workModel) predictScan(st shared.StationId, p task.ScannedPack, count int) (int, error) {
	switch {
	case m.status == task.Completed:
		return 0, task.ErrAlreadyCompleted
	case m.planQty == 0:
		return 0, task.ErrNoPickPlan
	}
	if err := m.heldBy(st); err != nil {
		return 0, err
	}
	eaches := count
	if m.planUnit == task.PickUnitCase {
		eaches = count * p.UnitsPerPack
	}
	switch {
	case count < 1:
		return 0, task.ErrInvalidScanCount
	case p.SKU != "SKU-1":
		return 0, task.ErrScanSkuMismatch
	case string(p.Level) != string(m.planUnit):
		return 0, task.ErrScanLevelMismatch
	case m.picked+eaches > m.planQty:
		return 0, task.ErrPickOverQuantity
	}
	return eaches, nil
}

func (m *workModel) doScan(t *rapid.T, st shared.StationId, p task.ScannedPack, count int) {
	got, err := m.tk.ConfirmPickScan(st, m.clock, p, count)
	want, wantErr := m.predictScan(st, p, count)
	m.expect(t, fmt.Sprintf("scan %d x %+v", count, p), err, wantErr)
	if got != want {
		t.Fatalf("scan %d x %+v added %d eaches, want %d", count, p, got, want)
	}
	m.picked += want
}

func (m *workModel) scan(t *rapid.T) {
	st := m.station(t)
	p := task.ScannedPack{GTIN: "g", SKU: rapid.SampledFrom([]string{"SKU-1", "SKU-1", "SKU-2"}).Draw(t, "scanSku"),
		Level:        rapid.SampledFrom([]task.PackLevel{task.PackLevelEach, task.PackLevelCase, task.PackLevelInner}).Draw(t, "level"),
		UnitsPerPack: wmUnitsPerCase}
	count := rapid.IntRange(-1, 4).Draw(t, "count")
	m.tick(t)
	m.doScan(t, st, p, count)
}

func (m *workModel) authorizeBreak(t *rapid.T) {
	st := m.station(t)
	now := m.tick(t)
	brk, err := m.tk.AuthorizeCaseBreak(st, now)
	var want error
	switch {
	case m.kind != "BREAK_CASE":
		want = task.ErrNotCaseBreakTask
	case m.status == task.Completed:
		want = task.ErrAlreadyCompleted
	default:
		want = m.heldBy(st)
	}
	m.expect(t, "authorize-break", err, want)
	if (want == nil) != (brk.LPN == "LPN-1") {
		t.Fatalf("AuthorizeCaseBreak returned %+v with error %v", brk, err)
	}
}

func (m *workModel) completeBreak(t *rapid.T) {
	st := m.station(t)
	now := m.tick(t)
	err := m.tk.CompleteCaseBreak(st, now)
	if m.kind != "BREAK_CASE" {
		m.expect(t, "complete-break", err, task.ErrNotCaseBreakTask)
		return
	}
	want := m.completable(st)
	m.expect(t, "complete-break", err, want)
	if want == nil {
		m.finish()
	}
}

// advance runs the next legal happy-path command (a claim with every capability, the scans the
// plan still needs, then the type's own completion by the owner), with the same postconditions
// as the random commands, so every type reaches COMPLETED within rapid's default checks.
func (m *workModel) advance(t *rapid.T) {
	m.tick(t)
	if !m.active() && m.status != task.Completed {
		m.doClaim(t, "s1", wmCaps, 60*time.Second)
		return
	}
	if m.status == task.Completed {
		return
	}
	if m.planQty > 0 && m.picked < m.planQty {
		left, level, upp := m.planQty-m.picked, task.PackLevelEach, 1
		if m.planUnit == task.PickUnitCase {
			left, level, upp = left/wmUnitsPerCase, task.PackLevelCase, wmUnitsPerCase
		}
		m.doScan(t, m.owner, task.ScannedPack{GTIN: "g", SKU: "SKU-1", Level: level, UnitsPerPack: upp}, left)
		return
	}
	m.advanceComplete(t)
}

func (m *workModel) advanceComplete(t *rapid.T) {
	st, now := m.owner, m.clock
	ok := task.RelocationConfirmation{Quantity: 3, FromBin: m.planFrom, ToBin: m.planTo}
	switch {
	case m.isRelocation():
		if ok.FromBin == "" {
			ok.FromBin = "OPEN-FROM"
		}
		if ok.ToBin == "" {
			ok.ToBin = "OPEN-TO"
		}
		err := m.tk.CompleteRelocation(st, now, ok)
		res, want := m.predictRelocation(st, ok)
		m.expect(t, "advance complete-relocation", err, want)
		m.result = res
	case m.kind == "REPLENISH":
		err := m.tk.CompleteReplenishment(st, now, ok)
		res, want := m.predictReplenishment(st, ok)
		m.expect(t, "advance complete-replenishment", err, want)
		m.repResult = res
	case m.kind == "BREAK_CASE":
		m.expect(t, "advance complete-break", m.tk.CompleteCaseBreak(st, now), m.completable(st))
	default:
		m.expect(t, "advance complete", m.tk.Complete(st, now), m.predictComplete(st))
	}
	m.finish()
}

// workView is everything the lifecycle exposes, compared as one value.
type workView struct {
	Status      task.Status
	Lease       *task.Lease
	Available   bool
	CPTMissed   bool
	ClaimedAt   *time.Time
	StartedAt   *time.Time
	Duration    *time.Time
	Picked      int
	Relocation  *task.RelocationResult
	Replenished *task.ReplenishmentResult
}

func workViewOf(tk *task.Task, now time.Time) workView {
	return workView{Status: tk.Status(), Lease: tk.Lease(), Available: tk.IsAvailable(now), CPTMissed: tk.IsCPTMissed(now),
		ClaimedAt: tk.ClaimedAt(), StartedAt: tk.WorkStartedAt(), Duration: tk.DurationBase(), Picked: tk.PickedEaches(),
		Relocation: tk.RelocationResult(), Replenished: tk.ReplenishmentResult()}
}

func (m *workModel) want() workView {
	v := workView{Status: m.status, ClaimedAt: m.claimedAt, StartedAt: m.startedAt, Duration: m.claimedAt, Picked: m.picked,
		Relocation: m.result, Replenished: m.repResult,
		Available: m.status == task.Pending || (m.status == task.Claimed && !m.active()),
		CPTMissed: m.status != task.Completed && !m.clock.Before(m.cpt)}
	if m.startedAt != nil {
		v.Duration = m.startedAt
	}
	if m.status == task.Claimed {
		v.Lease = &task.Lease{StationId: m.owner, Expiry: m.expiry}
	}
	return v
}

// check: the task agrees with the model, and rehydrating every persisted column (the way the
// repositories do) gives back the same task.
func (m *workModel) check(t *rapid.T) {
	got := workViewOf(m.tk, m.clock)
	if !reflect.DeepEqual(got, m.want()) {
		t.Fatalf("task %s\n got %+v\nwant %+v", m.kind, got, m.want())
	}
	tk := m.tk
	back := task.RehydrateTransfer(tk.Id(), tk.Type(), tk.Status(), tk.CPT(), tk.OrderRef(), tk.RequiredCapabilities(), tk.Lease(), tk.Fragile(), tk.GiftWrap(), tk.ClaimedAt(), tk.Transfer()).
		WithPickPlan(tk.PickPlan(), tk.PickedEaches()).WithRelocation(tk.Relocation(), tk.RelocationResult()).
		WithReplenishment(tk.Replenishment(), tk.ReplenishmentResult()).WithCaseBreak(tk.CaseBreak()).
		WithWorkStartedAt(tk.WorkStartedAt()).WithTransport(tk.Transport())
	if !reflect.DeepEqual(back, tk) {
		t.Fatalf("rehydrated task differs:\n got %+v\nwant %+v", back, tk)
	}
}

// newWorkTask builds the task of the drawn kind and sets the model's type-specific fields.
func (m *workModel) newWorkTask(t *rapid.T, cpt shared.CPT, req shared.CapabilitySet) *task.Task {
	switch m.kind {
	case "PICK_EACH", "PICK_CASE":
		m.planUnit, m.planQty = task.PickUnitEach, rapid.IntRange(1, 4).Draw(t, "planQty")
		if m.kind == "PICK_CASE" {
			m.planUnit, m.planQty = task.PickUnitCase, wmUnitsPerCase*rapid.IntRange(1, 2).Draw(t, "planCases")
		}
		plan, err := task.NewPickPlan("SKU-1", m.planQty, string(m.planUnit), "WH1", "A-01")
		if err != nil {
			t.Fatal(err)
		}
		return task.New("t-1", task.Pick, cpt, "order-1", req, false, false).WithPickPlan(&plan, 0)
	case "RELOCATE", "ASSIGN", "VACATE":
		m.planFrom, m.planTo = "A-01", "B-02"
		kind := map[string]string{"RELOCATE": "Relocate", "ASSIGN": "Assign", "VACATE": "Vacate"}[m.kind]
		if kind == "Assign" {
			m.planFrom = ""
		}
		if kind == "Vacate" {
			m.planTo = ""
		}
		mv, err := task.NewRelocationMove("plan-1", 3, kind, "SKU-1", m.planFrom, m.planTo)
		if err != nil {
			t.Fatal(err)
		}
		return task.NewRelocationTask("t-1", cpt, "order-1", req, mv)
	case "REPLENISH":
		m.planFrom, m.planTo = "R-01", "A-01"
		mv, err := task.NewReplenishmentMove("req-1", "SKU-1", m.planFrom, m.planTo, 12, "URGENT")
		if err != nil {
			t.Fatal(err)
		}
		return task.NewReplenishmentTask("t-1", cpt, "order-1", req, mv)
	case "BREAK_CASE":
		brk, err := task.NewCaseBreak("LPN-1", "SKU-1", "L-01", "t-0")
		if err != nil {
			t.Fatal(err)
		}
		return task.NewCaseBreakTask("t-1", cpt, "order-1", req, brk)
	case "PACK":
		return task.New("t-1", task.Pack, cpt, "order-1", req, true, true)
	}
	return task.New("t-1", task.Pick, cpt, "order-1", req, false, false)
}

func runWorkModel(t *testing.T, cov *modelCoverage, kind string) {
	rapid.Check(t, func(t *rapid.T) {
		start := time.Unix(rapid.Int64Range(0, 2_000_000_000).Draw(t, "start"), 0).UTC()
		cpt := start.Add(time.Duration(rapid.Int64Range(0, 900).Draw(t, "cptSec")) * time.Second)
		m := &workModel{kind: kind, cpt: cpt, clock: start, status: task.Pending}
		m.required = rapid.SliceOfNDistinct(rapid.SampledFrom(wmCaps), 0, 2, func(c shared.Capability) string { return string(c) }).Draw(t, "required")
		m.tk = m.newWorkTask(t, shared.NewCPT(cpt), shared.NewCapabilitySet(m.required...))
		cov.loop(t, []weightedAction{
			{"claim", 3, m.claim}, {"renew", 2, m.renew}, {"complete", 2, m.complete}, {"verify", 1, m.verify},
			{"sweep", 2, m.sweep}, {"startWork", 1, m.startWork}, {"completeRelocation", 2, m.completeRelocation},
			{"completeReplenishment", 2, m.completeReplenishment}, {"scan", 2, m.scan}, {"authorizeBreak", 1, m.authorizeBreak},
			{"completeBreak", 1, m.completeBreak}, {"advance", 4, m.advance},
		}, m.check, m.state)
	})
}

// TestTaskWorkModelProp drives one task of every work type (plain PICK, PICK with an EACH or
// CASE plan, PACK, RELOCATE / ASSIGN / VACATE, REPLENISH, BREAK_CASE) through random Claim /
// RenewLease / Complete / CompleteRelocation / CompleteReplenishment / ConfirmPickScan /
// AuthorizeCaseBreak / CompleteCaseBreak / VerifyHeldBy / ExpireLeaseIfDue / StartWork calls by
// random stations at random times: a task is held by at most one live lease, only its owner
// renews, scans or completes, an expired lease frees the task, every type completes only through
// its own command and confirmation, a refused call changes nothing (except freeing an expired
// lease, as documented), and the persisted columns rehydrate to the same task.
func TestTaskWorkModelProp(t *testing.T) {
	for _, kind := range wmKinds {
		t.Run(kind, func(t *testing.T) { runWorkModel(t, nil, kind) })
	}
}

// TestTaskWorkModelPropCoverage: for every work type each command runs and the task is seen
// PENDING, CLAIMED and COMPLETED.
func TestTaskWorkModelPropCoverage(t *testing.T) {
	for _, kind := range wmKinds {
		t.Run(kind, func(t *testing.T) {
			cov := newModelCoverage()
			runWorkModel(t, cov, kind)
			cov.require(t, kind+":PENDING", kind+":CLAIMED", kind+":COMPLETED")
		})
	}
}
