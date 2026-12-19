package consolidation_test

import (
	"errors"
	"sort"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/consolidation"
)

// consolidationModel is the oracle of one order's Rebin fan-in: the set of required line ids
// (as given, duplicates collapse) and the set that has arrived, as plain maps.
type consolidationModel struct {
	oc       *consolidation.OrderConsolidation
	required map[string]bool
	arrived  map[string]bool
	pool     []string // known lines plus ids outside the order
}

func (m *consolidationModel) state() string {
	switch {
	case len(m.arrived) == len(m.required):
		return "COMPLETE"
	case len(m.arrived) == 0:
		return "NONE_ARRIVED"
	default:
		return "PARTIAL"
	}
}

// arrive records one line drawn from the order's lines, a duplicate, or an unknown id.
func (m *consolidationModel) arrive(t *rapid.T) {
	id := rapid.SampledFrom(m.pool).Draw(t, "line")
	err := m.oc.RecordArrival(id)
	if !m.required[id] {
		if !errors.Is(err, consolidation.ErrUnknownLine) {
			t.Fatalf("RecordArrival(%q) outside the order: got %v, want ErrUnknownLine", id, err)
		}
		return
	}
	if err != nil {
		t.Fatalf("RecordArrival(%q) (already arrived %v): %v", id, m.arrived[id], err)
	}
	m.arrived[id] = true
}

func (m *consolidationModel) observe(t *rapid.T) {
	id := rapid.SampledFrom(m.pool).Draw(t, "line")
	if got := m.oc.HasArrived(id); got != m.arrived[id] {
		t.Fatalf("HasArrived(%q) = %v, model %v", id, got, m.arrived[id])
	}
}

func keysOf(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sorted(ids []string) []string {
	out := append([]string(nil), ids...)
	sort.Strings(out)
	return out
}

func equalIds(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// check: the getters agree with the model, completion is exactly "every required line
// arrived", and Rehydrate of the getters is the same tracker.
func (m *consolidationModel) check(t *rapid.T) {
	req, arr := sorted(m.oc.RequiredLineIds()), sorted(m.oc.ArrivedLineIds())
	if !equalIds(req, keysOf(m.required)) || !equalIds(arr, keysOf(m.arrived)) {
		t.Fatalf("required %v arrived %v, model %v %v", req, arr, keysOf(m.required), keysOf(m.arrived))
	}
	if got, want := m.oc.IsComplete(), m.state() == "COMPLETE"; got != want {
		t.Fatalf("IsComplete = %v, want %v (required %v arrived %v)", got, want, req, arr)
	}
	back := consolidation.Rehydrate(m.oc.OrderRef(), m.oc.RequiredLineIds(), m.oc.ArrivedLineIds())
	if back.OrderRef() != "order-1" || back.IsComplete() != m.oc.IsComplete() || !equalIds(sorted(back.ArrivedLineIds()), arr) || !equalIds(sorted(back.RequiredLineIds()), req) {
		t.Fatal("Rehydrate(getters) is not the same consolidation")
	}
}

func runConsolidationModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		lines := rapid.SliceOfN(rapid.SampledFrom([]string{"l-1", "l-2", "l-3", "l-4"}), 1, 6).Draw(t, "required")
		m := &consolidationModel{
			oc: consolidation.New("order-1", lines), required: map[string]bool{}, arrived: map[string]bool{},
			pool: []string{"l-1", "l-2", "l-3", "l-4", "other-order-line", ""},
		}
		for _, l := range lines {
			m.required[l] = true
		}
		cov.repeat(t, map[string]func(*rapid.T){"arrive": m.arrive, "observe": m.observe}, m.check, m.state)
	})
}

// TestOrderConsolidationModelProp drives one tracker through random RecordArrival / HasArrived
// calls with known, repeated and unknown line ids: an unknown line is refused with
// ErrUnknownLine and changes nothing, a redelivered arrival is a no-op success, and the order
// is complete exactly when every required line has arrived.
func TestOrderConsolidationModelProp(t *testing.T) { runConsolidationModel(t, nil) }

// TestOrderConsolidationModelPropCoverage: every action runs and every state is reached.
func TestOrderConsolidationModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runConsolidationModel(t, cov)
	cov.require(t, "NONE_ARRIVED", "PARTIAL", "COMPLETE")
}
