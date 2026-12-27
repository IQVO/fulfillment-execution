package usecases_test

import (
	"fmt"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

var rlNeedPool = []shared.Capability{"access:LIFT_HIGH", "access:STEP", "hu:pallet", "equip:reach-truck"}

type rlSession struct {
	id, unit string
	caps     shared.CapabilitySet
	open     bool
}

type rlLeasedTask struct {
	id    string
	needs []shared.Capability
}

func rlDrawCaps(t *rapid.T, label string, max int) []shared.Capability {
	return rapid.SliceOfNDistinct(rapid.SampledFrom(rlNeedPool), 0, max, func(c shared.Capability) shared.Capability { return c }).Draw(t, label)
}

// rlDrawWorld signs a few sessions on to a few units and leases a few tasks with
// random needs, all at the one station of the fixture.
func rlDrawWorld(t *rapid.T, f *rlFixture) (sessions []*rlSession, units map[string]bool, leased []rlLeasedTask) {
	units = map[string]bool{} // unit -> usable
	for i := range rapid.IntRange(1, 4).Draw(t, "sessions") {
		unit := fmt.Sprintf("u%d", rapid.IntRange(1, 3).Draw(t, "unit"))
		s := &rlSession{id: fmt.Sprintf("s%d", i), unit: unit, caps: shared.NewCapabilitySet(rlDrawCaps(t, "caps", 4)...), open: true}
		f.signOn(s.id, unit, rlStation, rlWho, s.caps)
		sessions = append(sessions, s)
		units[unit] = true
	}
	for i := range rapid.IntRange(1, 5).Draw(t, "tasks") {
		lt := rlLeasedTask{id: fmt.Sprintf("t%d", i), needs: rlDrawCaps(t, "needs", 3)}
		f.leased(lt.id, rlStation, lt.needs...)
		leased = append(leased, lt)
	}
	return sessions, units, leased
}

// rlHappen makes ONE thing happen: a sign-off of a drawn session, or a drawn
// unit going out of service. It returns the trigger the apply would raise.
func rlHappen(t *rapid.T, f *rlFixture, sessions []*rlSession, units map[string]bool) usecases.LeaseReleaseTrigger {
	if rapid.Bool().Draw(t, "signOffNotOutOfService") {
		s := sessions[rapid.IntRange(0, len(sessions)-1).Draw(t, "ended")]
		end := f.signOff(s.id, s.unit, rlStation, rlWho, epoch)
		s.open = false
		return usecases.LeaseReleaseTrigger{SessionEnded: &end}
	}
	unit := sessions[rapid.IntRange(0, len(sessions)-1).Draw(t, "unit down")].unit
	f.unitStatus(unit, "OUT_OF_SERVICE")
	units[unit] = false
	return usecases.LeaseReleaseTrigger{UnitUnusable: unit}
}

// rlHeld is the oracle: the capabilities of the sessions still open on usable units.
func rlHeld(sessions []*rlSession, units map[string]bool) shared.CapabilitySet {
	held := shared.NewCapabilitySet("pick")
	for _, s := range sessions {
		if !s.open || !units[s.unit] {
			continue
		}
		for c := range s.caps {
			held[c] = struct{}{}
		}
	}
	return held
}

func rlMissesAny(needs []shared.Capability, held shared.CapabilitySet) bool {
	for _, n := range needs {
		if !held.Contains(n) {
			return true
		}
	}
	return false
}

// The release against an oracle: after ONE sign-off or ONE unit going out of
// service, a task is back in the pool exactly when it needs something in the
// equipment namespaces that no remaining usable session of the occupant grants.
// Everything else is untouched, each release publishes exactly its two facts,
// and a second run of the same trigger changes nothing.
func TestPropReleaseLeases_MatchesTheOracleForAnyHeldEquipment(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		f := newRLFixture(usecases.EquipmentOn)
		sessions, units, leased := rlDrawWorld(t, f)
		trig := rlHappen(t, f, sessions, units)
		held := rlHeld(sessions, units)

		released := f.run(t, trig)
		want := 0
		for _, lt := range leased {
			if rlMissesAny(lt.needs, held) {
				want++
				f.wantReleased(t, lt.id)
			} else {
				f.wantLeased(t, lt.id)
			}
		}
		if released != want {
			t.Fatalf("released %d, oracle says %d", released, want)
		}
		if got := len(f.publisher.Events()); got != 2*want {
			t.Fatalf("published %d events for %d releases, want exactly TaskLeaseReleased and TaskAvailable each", got, want)
		}
		if again := f.run(t, trig); again != 0 || len(f.publisher.Events()) != 2*want {
			t.Fatalf("a second run released %d and published %d", again, len(f.publisher.Events()))
		}
	})
}
