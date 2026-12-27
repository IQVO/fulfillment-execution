package usecases_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// Three aisles of two bays, three levels each: small enough that rapid
// collides on the same aisle and slot often.
var (
	propAisles = []string{"WH1-STOR-AMB-A07", "WH1-STOR-AMB-A08", "WH1-STOR-AMB-A09"}
	propLevels = []string{"01", "03", "06"}
	propBays   = []string{"01", "02"}
	propClass  = []string{"", "FLOOR", "STEP", "LIFT_LOW", "LIFT_HIGH", "VNA"}
	propUnits  = []string{"EACH", "CASE", "PALLET"}
)

func propCode(aisle, bay, level string) string { return aisle + "-" + bay + "-" + level + "-A" }

type propProfile struct {
	class  string
	levels map[string]string
}

// propLayout is a layout as plain data, so a property can extend it.
type propLayout struct {
	aisles map[string]propProfile
	slots  map[string]string
}

func genProfile(rt *rapid.T) propProfile {
	p := propProfile{class: rapid.SampledFrom(propClass).Draw(rt, "class"), levels: map[string]string{}}
	for _, lvl := range propLevels {
		if c := rapid.SampledFrom(propClass).Draw(rt, "level class"); c != "" {
			p.levels[lvl] = c
		}
	}
	return p
}

func genLayout(rt *rapid.T) propLayout {
	l := propLayout{aisles: map[string]propProfile{}, slots: map[string]string{}}
	for _, a := range propAisles {
		if rapid.Bool().Draw(rt, "aisle declared") {
			l.aisles[a] = genProfile(rt)
		}
		for _, bay := range propBays {
			for _, lvl := range propLevels {
				if rapid.Bool().Draw(rt, "slot declared") {
					l.slots[propCode(a, bay, lvl)] = rapid.SampledFrom(propUnits).Draw(rt, "unit")
				}
			}
		}
	}
	return l
}

func (l propLayout) store(t tb) *countingLayout {
	c := newCountingLayout()
	for a, p := range l.aisles {
		c.declare(t, a, p.class, p.levels)
	}
	for code, unit := range l.slots {
		c.slot(t, code, unit)
	}
	return c
}

// extend adds profiles and slots for keys the layout does not have yet.
func (l propLayout) extend(rt *rapid.T) propLayout {
	out := propLayout{aisles: map[string]propProfile{}, slots: map[string]string{}}
	for k, v := range l.aisles {
		out.aisles[k] = v
	}
	for k, v := range l.slots {
		out.slots[k] = v
	}
	for _, a := range propAisles {
		if _, has := out.aisles[a]; !has && rapid.Bool().Draw(rt, "add aisle") {
			out.aisles[a] = genProfile(rt)
		}
		for _, bay := range propBays {
			for _, lvl := range propLevels {
				code := propCode(a, bay, lvl)
				if _, has := out.slots[code]; !has && rapid.Bool().Draw(rt, "add slot") {
					out.slots[code] = rapid.SampledFrom(propUnits).Draw(rt, "added unit")
				}
			}
		}
	}
	return out
}

func genCode(rt *rapid.T, label string) string {
	return propCode(rapid.SampledFrom(propAisles).Draw(rt, label+" aisle"), rapid.SampledFrom(propBays).Draw(rt, label+" bay"), rapid.SampledFrom(propLevels).Draw(rt, label+" level"))
}

// genTask is a task of one of the four located types; a move always has two
// different bins.
func genTask(rt *rapid.T) func(tb) *task.Task {
	from := genCode(rt, "from")
	to := genCode(rt, "to")
	for to == from {
		to = genCode(rt, "to again")
	}
	switch rapid.SampledFrom([]task.Type{task.Pick, task.BreakCase, task.Replenish, task.Relocate}).Draw(rt, "type") {
	case task.Pick:
		return func(x tb) *task.Task { return newPick(x, "WH1", from) }
	case task.BreakCase:
		return func(x tb) *task.Task { return newBreakCase(x, from) }
	case task.Replenish:
		return func(x tb) *task.Task { return newReplenish(x, from, to) }
	default:
		return func(x tb) *task.Task { return newRelocate(x, from, to) }
	}
}

func deriveOn(t tb, l propLayout, mk func(tb) *task.Task) []string {
	tk := mk(t)
	if err := deriver(usecases.EquipmentOn, l.store(t), nil).Apply(context.Background(), tk); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	return tk.RequiredCapabilityNames()
}

// Deriving twice is the same set: over fresh tasks, and over one task.
func TestPropNeedsDeriver_DerivingTwiceIsTheSameSet(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		layout := genLayout(rt)
		mk := genTask(rt)
		first := deriveOn(rt, layout, mk)
		if second := deriveOn(rt, layout, mk); !slices.Equal(first, second) {
			rt.Fatalf("two derivations differ: %v vs %v", first, second)
		}
		tk := mk(rt)
		d := deriver(usecases.EquipmentOn, layout.store(rt), nil)
		for i := 0; i < 2; i++ {
			if err := d.Apply(context.Background(), tk); err != nil {
				rt.Fatalf("Apply %d: %v", i, err)
			}
		}
		if got := tk.RequiredCapabilityNames(); !slices.Equal(got, first) {
			rt.Fatalf("applying twice to one task = %v, want %v", got, first)
		}
	})
}

// Adding a profile or a slot the copy did not have never removes a need.
func TestPropNeedsDeriver_AddingAProfileNeverRemovesANeed(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		layout := genLayout(rt)
		more := layout.extend(rt)
		mk := genTask(rt)
		before, after := deriveOn(rt, layout, mk), deriveOn(rt, more, mk)
		for _, c := range before {
			if !slices.Contains(after, c) {
				rt.Fatalf("a need was removed by adding facts: %v -> %v", before, after)
			}
		}
	})
}

// The path's own capabilities are never lost, and every addition is in an
// equipment namespace.
func TestPropNeedsDeriver_OnlyEquipmentNeedsAreAdded(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		layout := genLayout(rt)
		mk := genTask(rt)
		base := mk(rt).RequiredCapabilityNames()
		got := deriveOn(rt, layout, mk)
		for _, c := range base {
			if !slices.Contains(got, c) {
				rt.Fatalf("path capability %q lost: %v", c, got)
			}
		}
		for _, c := range got {
			if !slices.Contains(base, c) && !strings.HasPrefix(c, "access:") && !strings.HasPrefix(c, "hu:") {
				rt.Fatalf("derived %q is not an access: or hu: need", c)
			}
		}
	})
}

// Shadow never stamps anything, whatever the layout.
func TestPropNeedsDeriver_ShadowNeverStamps(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		layout := genLayout(rt)
		mk := genTask(rt)
		want := mk(rt).RequiredCapabilityNames()
		tk := mk(rt)
		if err := deriver(usecases.EquipmentShadow, layout.store(rt), &recordingNeedsObserver{}).Apply(context.Background(), tk); err != nil {
			rt.Fatalf("Apply: %v", err)
		}
		if got := tk.RequiredCapabilityNames(); !slices.Equal(got, want) {
			rt.Fatalf("shadow changed the capabilities: %v -> %v", want, got)
		}
	})
}
