package usecases_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

var ewAllCaps = []shared.Capability{"access:LIFT_HIGH", "hu:pallet", "equip:reach-truck"}

// ewModel is the oracle of the sweep: for every task, whether it is Pending,
// what it needs, when a pass first found it uncovered in this episode and
// whether this episode was reported; and for the site, which sessions are open.
type ewModel struct {
	needs     map[string]shared.CapabilitySet
	pending   map[string]bool
	firstSeen map[string]time.Time
	reported  map[string]bool
	sessions  map[string]shared.CapabilitySet
}

func (m *ewModel) union() shared.CapabilitySet {
	out := shared.CapabilitySet{}
	for _, caps := range m.sessions {
		for c := range caps {
			out[c] = struct{}{}
		}
	}
	return out
}

func ewDrawCaps(rt *rapid.T, label string) shared.CapabilitySet {
	out := shared.CapabilitySet{}
	for i, c := range ewAllCaps {
		if rapid.Bool().Draw(rt, fmt.Sprintf("%s-%d", label, i)) {
			out[c] = struct{}{}
		}
	}
	return out
}

// Property: over any interleaving of sign-ons, sign-offs, claims and passes at
// any times, a task is reported at most once per episode, only when it is
// uncovered at that pass and has been seen uncovered for at least the grace,
// it is reported at the FIRST pass where that holds, the missing list is
// exactly its needs minus the union, and a covered task is never reported.
func TestSweepEquipmentWaits_Property(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		f := newEWFixture(usecases.EquipmentOn)
		m := &ewModel{needs: map[string]shared.CapabilitySet{}, pending: map[string]bool{}, firstSeen: map[string]time.Time{},
			reported: map[string]bool{}, sessions: map[string]shared.CapabilitySet{}}
		tasks := rapid.IntRange(1, 6).Draw(rt, "tasks")
		for i := 0; i < tasks; i++ {
			id := fmt.Sprintf("t-%d", i)
			needs := ewDrawCaps(rt, id)
			if len(needs) == 0 {
				needs = shared.NewCapabilitySet(ewAllCaps[0])
			}
			caps := make([]shared.Capability, 0, len(needs))
			for c := range needs {
				caps = append(caps, c)
			}
			f.pending(id, caps...)
			m.needs[id], m.pending[id] = needs, true
		}
		session := 0
		steps := rapid.IntRange(1, 30).Draw(rt, "steps")
		for step := 0; step < steps; step++ {
			f.clock.Advance(time.Duration(rapid.IntRange(0, 400).Draw(rt, "dt")) * time.Second)
			switch rapid.IntRange(0, 3).Draw(rt, "op") {
			case 0:
				session++
				id, caps := fmt.Sprintf("s-%d", session), ewDrawCaps(rt, "grants")
				f.signOn(id, "unit-"+id, "WH1", caps)
				m.sessions[id] = caps
			case 1:
				for id := range m.sessions {
					f.signOff(id, "unit-"+id)
					delete(m.sessions, id)
					break
				}
			case 2:
				claimOne(rt, f, m)
			case 3:
				ewPass(rt, f, m)
			}
		}
		ewPass(rt, f, m)
	})
}

// claimOne claims (and so ends the episode of) one pending task.
func claimOne(rt *rapid.T, f *ewFixture, m *ewModel) {
	for id, pending := range m.pending {
		if !pending {
			continue
		}
		tk := f.task(rt, id)
		if err := tk.Claim("S-9", withPick(m.needs[id]), f.clock.Now(), time.Hour); err != nil {
			rt.Fatalf("claim: %v", err)
		}
		if ok, err := f.tasks.SaveClaim(f.ctx, tk, f.clock.Now()); err != nil || !ok {
			rt.Fatalf("SaveClaim: %v %v", ok, err)
		}
		m.pending[id] = false
		delete(m.firstSeen, id)
		m.reported[id] = false
		return
	}
}

// ewPass runs one sweep and checks it against the model.
func ewPass(rt *rapid.T, f *ewFixture, m *ewModel) {
	now := f.clock.Now()
	before := len(f.waiting())
	f.sweep(rt)
	got := map[string][]string{}
	for _, w := range f.waiting()[before:] {
		if _, dup := got[string(w.TaskId)]; dup {
			rt.Fatalf("%s reported twice in one pass", w.TaskId)
		}
		got[string(w.TaskId)] = w.Missing
	}
	held := m.union()
	for id, needs := range m.needs {
		missing, wasReported := got[id]
		if !m.pending[id] {
			if wasReported {
				rt.Fatalf("%s is not pending and was reported", id)
			}
			continue
		}
		ewCheckTask(rt, m, id, ewMissingOf(needs, held), missing, wasReported, now)
	}
}

// ewMissingOf is the oracle's missing list: needs minus held, sorted.
func ewMissingOf(needs, held shared.CapabilitySet) []string {
	var want []string
	for _, c := range slices.Sorted(slices.Values(ewAllCaps)) {
		if needs.Contains(c) && !held.Contains(c) {
			want = append(want, string(c))
		}
	}
	return want
}

// ewCheckTask checks one pending task of one pass against the model and moves
// the model on.
func ewCheckTask(rt *rapid.T, m *ewModel, id string, want, missing []string, wasReported bool, now time.Time) {
	if len(want) == 0 {
		delete(m.firstSeen, id) // covered: the sighting is forgotten
		if wasReported {
			rt.Fatalf("%s is covered and was reported (missing %v)", id, missing)
		}
		return
	}
	seen, hadSeen := m.firstSeen[id]
	due := !m.reported[id] && hadSeen && !now.Before(seen.Add(ewGrace))
	switch {
	case due && !wasReported:
		rt.Fatalf("%s was due (seen %v, now %v) and was not reported", id, seen, now)
	case !due && wasReported:
		rt.Fatalf("%s was reported but was not due (seen=%v hadSeen=%v already reported=%v)", id, seen, hadSeen, m.reported[id])
	case wasReported:
		m.reported[id] = true
		if fmt.Sprint(missing) != fmt.Sprint(want) {
			rt.Fatalf("%s missing = %v, want %v", id, missing, want)
		}
	}
	if !hadSeen {
		m.firstSeen[id] = now
	}
}

func withPick(needs shared.CapabilitySet) shared.CapabilitySet {
	out := shared.NewCapabilitySet("pick")
	for c := range needs {
		out[c] = struct{}{}
	}
	return out
}
