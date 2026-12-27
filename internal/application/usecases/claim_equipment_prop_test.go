package usecases_test

import (
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

var equipVocabulary = []shared.Capability{lift, pallet, reachTr, "access:STEP", "hazmat"}

func drawCaps(t *rapid.T, label string) []shared.Capability {
	var out []shared.Capability
	for i, c := range equipVocabulary {
		if rapid.Bool().Draw(t, label+"-"+string(equipVocabulary[i])) {
			out = append(out, c)
		}
	}
	return out
}

// The effective-capability union is monotone: adding a grant never makes a
// claim fail. Over any pool, any registered set and any grants G, a claim
// that is served under G is served under G plus more, and an
// equipment-required refusal under the larger set implies the claim was not
// served under the smaller one.
func TestPropClaimNext_EquipmentUnionIsMonotone(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 5).Draw(t, "tasks")
		needs := make([][]shared.Capability, n)
		for i := range needs {
			needs[i] = drawCaps(t, "need")
		}
		registered := drawCaps(t, "registered")
		small := drawCaps(t, "grants")
		large := append(append([]shared.Capability{}, small...), drawCaps(t, "extra")...)
		mode := rapid.SampledFrom([]usecases.EquipmentMode{usecases.EquipmentOn, usecases.EquipmentShadow}).Draw(t, "mode")

		run := func(grants []shared.Capability) (*task.Task, error) {
			f := newEquipFixture(mode)
			f.station(t, "a", append([]shared.Capability{"pick"}, registered...)...)
			for i, need := range needs {
				f.pick(t, "t"+string(rune('a'+i)), "WH1", i+1, append([]shared.Capability{"pick"}, need...)...)
			}
			f.grants.SignOn("s1", "a", epoch.Add(-1), grants...)
			return f.claim.Execute(f.ctx, "s1", task.Pick)
		}
		_, errSmall := run(small)
		gotLarge, errLarge := run(large)

		if mode == usecases.EquipmentShadow {
			// Shadow never reads grants into the claim: both answers equal.
			if (errSmall == nil) != (errLarge == nil) {
				t.Fatalf("shadow answers differ with grants: %v vs %v", errSmall, errLarge)
			}
			return
		}
		if errSmall == nil && errLarge != nil {
			t.Fatalf("adding grants made a served claim fail: %v", errLarge)
		}
		if errors.Is(errLarge, usecases.ErrEquipmentRequired) && errSmall == nil {
			t.Fatal("equipment-required under more grants while the smaller set was served")
		}
		if errLarge == nil && gotLarge.Status() != task.Claimed {
			t.Fatalf("served task is %s", gotLarge.Status())
		}
	})
}
