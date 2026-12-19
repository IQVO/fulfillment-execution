package task_test

import (
	"sort"
	"testing"
)

// modelCoverage counts, across one rapid.Check run, which actions of a model-based test
// ran and which model states were reached ("test your generators", Hughes section 4). A
// model test that never reaches the interesting states passes without testing anything.
// A nil *modelCoverage counts nothing, so the plain property and its coverage twin share
// one harness. The task models drive it through loop (model_loop_test.go).
type modelCoverage struct {
	declared map[string]bool
	actions  map[string]int
	states   map[string]int
}

func newModelCoverage() *modelCoverage {
	return &modelCoverage{declared: map[string]bool{}, actions: map[string]int{}, states: map[string]int{}}
}

// require fails unless every declared action ran and every state in states was reached.
func (c *modelCoverage) require(t *testing.T, states ...string) {
	t.Helper()
	var missing []string
	for name := range c.declared {
		if c.actions[name] == 0 {
			missing = append(missing, "action "+name)
		}
	}
	for _, s := range states {
		if c.states[s] == 0 {
			missing = append(missing, "state "+s)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Fatalf("generator never reached %v (actions %v, states %v)", missing, c.actions, c.states)
	}
}
