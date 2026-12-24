package task_test

import "pgregory.net/rapid"

// weightedAction is one command of an explicit-loop model test, drawn with the given weight.
type weightedAction struct {
	name   string
	weight int
	run    func(*rapid.T)
}

// loop runs an explicit 5-80 step model test: each step draws one action by weight, runs it,
// then the invariant check, and records the action and the state reached (a nil *modelCoverage
// records nothing). The task models use it instead of t.Repeat because a uniform draw over a
// dozen commands rarely carries a task through claim and its type-specific completion (or a
// transport through repeated failures to exhaustion) inside rapid's default 100 checks, which
// is what gremlins runs; the weighted "advance" command keeps the deep states reachable.
func (c *modelCoverage) loop(t *rapid.T, actions []weightedAction, check func(*rapid.T), state func() string) {
	total := 0
	for _, a := range actions {
		total += a.weight
		if c != nil {
			c.declared[a.name] = true
		}
	}
	steps := rapid.IntRange(5, 80).Draw(t, "steps")
	for i := 0; i < steps; i++ {
		r := rapid.IntRange(0, total-1).Draw(t, "action")
		for _, a := range actions {
			if r >= a.weight {
				r -= a.weight
				continue
			}
			a.run(t)
			if c != nil {
				c.actions[a.name]++
			}
			break
		}
		check(t)
		if c != nil {
			c.states[state()]++
		}
	}
}
