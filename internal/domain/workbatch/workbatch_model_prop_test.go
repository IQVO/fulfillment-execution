package workbatch_test

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/workbatch"
)

// wbModelClasses are the DOT hazard classes the generator draws. Among them only 2 and 3 are
// incompatible on one cart (49 CFR 177.848 segregation table); 0 is unclassified and 9 is
// compatible with both. The model keeps this one pair itself instead of asking the package.
var wbModelClasses = []int{0, 0, 0, 2, 3, 9}

func wbModelConflict(a, b int) bool { return (a == 2 && b == 3) || (a == 3 && b == 2) }

var wbModelCPT = time.Date(2026, 3, 1, 16, 0, 0, 0, time.UTC)

// wbModelMember is the model's view of one member.
type wbModelMember struct {
	id    shared.TaskId
	state workbatch.MemberState
}

// workBatchModel is the oracle of one batch: its members in stop order with their states,
// the batch status, version and the two closing instants, advanced by the ADR 0063 rules.
type workBatchModel struct {
	b        *workbatch.WorkBatch
	members  []wbModelMember
	status   workbatch.Status
	version  int64
	formedAt time.Time
	closedAt time.Time
	clock    time.Time
}

func (m *workBatchModel) state() string { return string(m.status) }

func (m *workBatchModel) find(id shared.TaskId) *wbModelMember {
	for i := range m.members {
		if m.members[i].id == id {
			return &m.members[i]
		}
	}
	return nil
}

func (m *workBatchModel) firstOpen() int {
	for i, mm := range m.members {
		if mm.state == workbatch.MemberOpen {
			return i
		}
	}
	return -1
}

// pick draws a member id, or an id outside the batch.
func (m *workBatchModel) pick(t *rapid.T) shared.TaskId {
	ids := []shared.TaskId{"stranger"}
	for _, mm := range m.members {
		ids = append(ids, mm.id)
	}
	return rapid.SampledFrom(ids).Draw(t, "task")
}

func (m *workBatchModel) tick(t *rapid.T) time.Time {
	m.clock = m.clock.Add(time.Duration(rapid.IntRange(0, 600).Draw(t, "tickSec")) * time.Second)
	return m.clock
}

func (m *workBatchModel) expect(t *rapid.T, op string, got, want error) {
	switch {
	case want != nil && !errors.Is(got, want):
		t.Fatalf("%s on %s batch: got %v, want %v", op, m.status, got, want)
	case want == nil && got != nil:
		t.Fatalf("%s on %s batch: unexpected %v", op, m.status, got)
	}
}

// predictComplete is the refusal table of CompleteMember.
func (m *workBatchModel) predictComplete(id shared.TaskId) error {
	mm := m.find(id)
	switch {
	case m.status != workbatch.StatusOpen:
		return workbatch.ErrBatchNotOpen
	case mm == nil:
		return workbatch.ErrMemberNotInBatch
	case mm.state == workbatch.MemberCompleted:
		return workbatch.ErrMemberAlreadyCompleted
	case mm.state == workbatch.MemberDetached:
		return workbatch.ErrMemberDetached
	}
	return nil
}

func (m *workBatchModel) complete(t *rapid.T) {
	id, at := m.pick(t), m.tick(t)
	want := m.predictComplete(id)
	m.expect(t, "complete "+string(id), m.b.CompleteMember(id, at), want)
	if want != nil {
		return
	}
	m.find(id).state = workbatch.MemberCompleted
	m.version++
	if m.firstOpen() < 0 {
		m.status, m.closedAt = workbatch.StatusCompleted, at
	}
}

// detach: a detached member detaches again as a no-op. Observation O-1 (PBT.md): detaching a
// COMPLETED member of a still-open batch is accepted and turns it DETACHED; O-2: a repeated
// detach once the batch is ABANDONED is refused with ErrBatchNotOpen. Both pinned as they are.
func (m *workBatchModel) detach(t *rapid.T) {
	id, at := m.pick(t), m.tick(t)
	mm := m.find(id)
	err := m.b.DetachMember(id, at)
	switch {
	case m.status != workbatch.StatusOpen:
		m.expect(t, "detach "+string(id), err, workbatch.ErrBatchNotOpen)
	case mm == nil:
		m.expect(t, "detach "+string(id), err, workbatch.ErrMemberNotInBatch)
	case mm.state == workbatch.MemberDetached:
		m.expect(t, "detach "+string(id), err, nil)
	default:
		m.expect(t, "detach "+string(id), err, nil)
		mm.state = workbatch.MemberDetached
		m.version++
		if m.firstOpen() < 0 {
			m.status, m.closedAt = workbatch.StatusAbandoned, at
		}
	}
}

// wbView is everything a batch exposes, compared as one value.
type wbView struct {
	Status         workbatch.Status
	Version        int64
	States         []string
	Open           []string
	Next           string
	CompletedAt    *time.Time
	AbandonedAt    *time.Time
	Walk           int64
	FormedAt       time.Time
	Id, Station    string
	CPT            time.Time
	StopSeqs, Cmpt []int
}

func viewOf(b *workbatch.WorkBatch) wbView {
	v := wbView{Status: b.Status(), Version: b.Version(), CompletedAt: b.CompletedAt(), AbandonedAt: b.AbandonedAt(),
		Walk: b.WalkSeconds(), FormedAt: b.FormedAt(), Id: string(b.Id()), Station: string(b.StationId()), CPT: b.CPT()}
	for _, mm := range b.Members() {
		v.States = append(v.States, string(mm.TaskId)+"="+string(mm.State))
		v.StopSeqs, v.Cmpt = append(v.StopSeqs, mm.StopSeq), append(v.Cmpt, mm.Compartment)
	}
	for _, mm := range b.OpenMembers() {
		v.Open = append(v.Open, string(mm.TaskId))
	}
	if n := b.NextOpenMember(); n != nil {
		v.Next = string(n.TaskId)
	}
	return v
}

func (m *workBatchModel) want() wbView {
	v := wbView{Status: m.status, Version: m.version, FormedAt: m.formedAt, Id: "b-1", Station: "st-1", CPT: wbModelCPT}
	for i, mm := range m.members {
		v.States = append(v.States, string(mm.id)+"="+string(mm.state))
		v.StopSeqs, v.Cmpt = append(v.StopSeqs, i+1), append(v.Cmpt, i+1)
		if mm.state == workbatch.MemberOpen {
			v.Open = append(v.Open, string(mm.id))
		}
	}
	if i := m.firstOpen(); i >= 0 {
		v.Next = string(m.members[i].id)
	}
	closed := m.closedAt
	switch m.status {
	case workbatch.StatusCompleted:
		v.CompletedAt = &closed
		v.Walk = int64(closed.Sub(m.formedAt) / time.Second)
	case workbatch.StatusAbandoned:
		v.AbandonedAt = &closed
	}
	return v
}

// check: every getter agrees with the model, and Rehydrate of the getters is the same batch.
func (m *workBatchModel) check(t *rapid.T) {
	got, want := viewOf(m.b), m.want()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("batch\n got %+v\nwant %+v", got, want)
	}
	b := m.b
	back := workbatch.Rehydrate(b.Id(), b.StationId(), b.CPT(), append([]workbatch.Member(nil), b.Members()...), b.Status(), b.Version(), b.FormedAt(), b.CompletedAt(), b.AbandonedAt())
	if !reflect.DeepEqual(viewOf(back), got) {
		t.Fatalf("Rehydrate(getters) = %+v, want %+v", viewOf(back), got)
	}
}

// drawMembers draws 0..5 candidate members; each may carry one formation fault.
func drawMembers(t *rapid.T) []workbatch.Member {
	n := rapid.IntRange(0, 5).Draw(t, "n")
	out := make([]workbatch.Member, 0, n)
	for i := 0; i < n; i++ {
		mm := workbatch.Member{
			TaskId: shared.TaskId(fmt.Sprintf("t-%d", i)), Cpt: wbModelCPT, FromBin: fmt.Sprintf("A-%02d", i),
			HazardClass: rapid.SampledFrom(wbModelClasses).Draw(t, "class"), Rank: rapid.IntRange(0, 3).Draw(t, "rank"),
		}
		switch rapid.IntRange(0, 15).Draw(t, "fault") {
		case 0:
			mm.FromBin = ""
		case 1:
			mm.Cpt = wbModelCPT.Add(time.Minute)
		}
		out = append(out, mm)
	}
	return out
}

// rankOrder is the model's stop order: ranks ascending, input order kept within a rank.
func rankOrder(in []workbatch.Member) []workbatch.Member {
	var out []workbatch.Member
	for r := 0; r <= 3; r++ {
		for _, mm := range in {
			if mm.Rank == r {
				out = append(out, mm)
			}
		}
	}
	return out
}

// predictForm is Form's refusal table: size first, then the members in stop order, each
// checked for a pick face, the anchor's band and a hazard conflict with an earlier stop.
func predictForm(maximum int, members []workbatch.Member) error {
	if len(members) < 1 || len(members) > maximum {
		return workbatch.ErrBatchSize
	}
	ordered := rankOrder(members)
	for i, mm := range ordered {
		switch {
		case mm.FromBin == "":
			return workbatch.ErrMemberNotPickable
		case !mm.Cpt.Equal(wbModelCPT):
			return workbatch.ErrCrossesPriorityBand
		}
		for _, prev := range ordered[:i] {
			if wbModelConflict(prev.HazardClass, mm.HazardClass) {
				return workbatch.ErrSegregationConflict
			}
		}
	}
	return nil
}

func form(t *rapid.T) (*workBatchModel, bool) {
	maximum := rapid.IntRange(1, 5).Draw(t, "maximum")
	members := drawMembers(t)
	var formedAt []time.Time
	walkStart := wbModelCPT
	if rapid.Bool().Draw(t, "clocked") {
		walkStart = wbModelCPT.Add(-time.Duration(rapid.IntRange(0, 3600).Draw(t, "earlySec")) * time.Second)
		formedAt = append(formedAt, walkStart)
	}
	b, err := workbatch.Form("b-1", "st-1", maximum, wbModelCPT, members, formedAt...)
	want := predictForm(maximum, members)
	if want != nil {
		if !errors.Is(err, want) || b != nil {
			t.Fatalf("Form(max %d, %+v) = %v, %v; want nil, %v", maximum, members, b, err, want)
		}
		return nil, false
	}
	if err != nil {
		t.Fatalf("Form(max %d, %+v): %v", maximum, members, err)
	}
	m := &workBatchModel{b: b, status: workbatch.StatusOpen, version: 1, formedAt: walkStart, clock: wbModelCPT}
	for _, mm := range rankOrder(members) {
		m.members = append(m.members, wbModelMember{id: mm.TaskId, state: workbatch.MemberOpen})
	}
	return m, true
}

func runWorkBatchModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		m, ok := form(t)
		if cov != nil {
			cov.states["FORMED="+fmt.Sprint(ok)]++
		}
		if !ok {
			return
		}
		cov.repeat(t, map[string]func(*rapid.T){"complete": m.complete, "detach": m.detach}, m.check, m.state)
	})
}

// TestWorkBatchModelProp forms a batch from random candidates (sizes 0..5 against a maximum,
// missing pick faces, a foreign band, conflicting hazard classes, tied ranks) and drives it
// through random CompleteMember / DetachMember calls on members and strangers: Form refuses
// exactly the documented invariants, stops follow rank order, a refused command changes
// nothing, the last completion completes the batch and the last detach abandons it.
func TestWorkBatchModelProp(t *testing.T) { runWorkBatchModel(t, nil) }

// TestWorkBatchModelPropCoverage: both actions run, formation succeeds and fails, and every
// batch status is reached.
func TestWorkBatchModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runWorkBatchModel(t, cov)
	cov.require(t, "FORMED=true", "FORMED=false", "OPEN", "COMPLETED", "ABANDONED")
}
