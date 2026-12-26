package usecases

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/equipmentneed"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// ErrNeedsDeriverNotWired is returned by NeedsDeriver.Apply when the policy
// is shadow or on, the task has something to derive and a layout copy port is
// missing. A deriver that silently skipped would leave an equipment task
// unconstrained, the unsafe outcome (ADR 0072 decision 4), so it is a wiring
// error that fails the creation.
var ErrNeedsDeriverNotWired = errors.New("usecases: equipment needs deriver has no layout copy to read")

// NeedsDeriver derives, at creation, the equipment a new task needs from the
// local copies of facility-layout (ADR 0072 decisions 3-5) and, under the
// policy on, stamps it on the task before it is saved, so the same row,
// TaskAvailable.required_capabilities and GET /tasks carry it. Under shadow
// it only counts and logs what it would have stamped. A nil *NeedsDeriver, a
// zero Policy and the mode off are the same thing: Apply changes nothing and
// reads nothing.
type NeedsDeriver struct {
	Policy EquipmentPolicy
	Aisles ports.AisleAccessLookup
	Slots  ports.SlotHandlingUnitLookup
	// Observer counts derived needs and failed reads; nil records nothing.
	Observer ports.EquipmentNeedsObserver
	// Logger receives the shadow DEBUG line and the shadow read WARN. Nil
	// means slog.Default().
	Logger *slog.Logger
}

func (d *NeedsDeriver) logger() *slog.Logger {
	if d.Logger != nil {
		return d.Logger
	}
	return slog.Default()
}

// Apply derives the needs of a task that is still Pending and not yet saved.
//
// A task with no layout locations (everything made through POST /tasks, and
// every type but PICK, RELOCATE, REPLENISH and BREAK_CASE), a task whose site
// cannot be determined and a task outside the site allow-list are not
// derived and read nothing. A copy MISS means no requirement. A copy READ
// ERROR fails the creation under on, so the WorkReleased is retried: this
// differs on purpose from the claim path, which falls back, because an
// unconstrained equipment task is the unsafe outcome. Under shadow nothing
// may change what the service does, so the error is counted, logged and the
// creation goes on.
func (d *NeedsDeriver) Apply(ctx context.Context, t *task.Task) error {
	if d == nil || !d.Policy.active() {
		return nil
	}
	locations := t.NeedLocations()
	if len(locations) == 0 || !d.Policy.subject(t) {
		return nil
	}
	if d.Aisles == nil || d.Slots == nil {
		return ErrNeedsDeriverNotWired
	}
	view := &copyLayout{ctx: ctx, aisles: d.Aisles, slots: d.Slots}
	needs := equipmentneed.Derive(t.Type(), locations, view)
	if view.err != nil {
		if d.Observer != nil {
			d.Observer.NeedsReadFailed(ctx, t.Type())
		}
		if d.Policy.Mode == EquipmentOn {
			return fmt.Errorf("derive equipment needs of task %s: %w", logSafe(string(t.Id())), view.err)
		}
		d.logger().WarnContext(ctx, "equipment needs not derived (shadow): a layout copy could not be read",
			"task_id", logSafe(string(t.Id())), "task_type", logSafe(string(t.Type())), "error", logSafe(errdesc.Safe(view.err)))
		return nil
	}
	if len(needs) == 0 {
		return nil
	}
	if d.Policy.Mode == EquipmentShadow {
		d.countShadow(ctx, t, needs)
		return nil
	}
	return t.AddRequiredCapabilities(needs)
}

// countShadow counts and logs what shadow would have stamped, in a stable
// order.
func (d *NeedsDeriver) countShadow(ctx context.Context, t *task.Task, needs shared.CapabilitySet) {
	names := make([]string, 0, len(needs))
	for c := range needs {
		names = append(names, string(c))
	}
	slices.Sort(names)
	if d.Observer != nil {
		for _, n := range names {
			d.Observer.NeedDerived(ctx, t.Type(), shared.Capability(n))
		}
	}
	safe := make([]string, 0, len(names))
	for _, n := range names {
		safe = append(safe, logSafe(n))
	}
	d.logger().DebugContext(ctx, "equipment needs derived (shadow): not stamped",
		"task_id", logSafe(string(t.Id())), "task_type", logSafe(string(t.Type())), "needs", safe)
}

// copyLayout answers equipmentneed.LayoutView from the two read ports for ONE
// derivation: a pure rule asks it synchronously, so it reads on demand (each
// aisle and slot at most once, only what Derive asks for: a PICK never reaches
// the slot copy) and keeps the first read error, after which it answers
// "absent" without reading again. The caller checks err once Derive returns.
type copyLayout struct {
	ctx    context.Context
	aisles ports.AisleAccessLookup
	slots  ports.SlotHandlingUnitLookup

	profiles map[string]profileRead
	units    map[string]unitRead
	err      error
}

type profileRead struct {
	profile equipmentneed.AisleProfile
	ok      bool
}

type unitRead struct {
	unit string
	ok   bool
}

func (l *copyLayout) AccessClassOf(aisleId, level string) (string, bool) {
	if l.err != nil {
		return "", false
	}
	read, seen := l.profiles[aisleId]
	if !seen {
		profile, ok, err := l.aisles.AccessProfileOf(l.ctx, aisleId)
		if err != nil {
			l.err = fmt.Errorf("read the access profile of aisle %s: %w", logSafe(aisleId), err)
			return "", false
		}
		read = profileRead{profile, ok}
		if l.profiles == nil {
			l.profiles = map[string]profileRead{}
		}
		l.profiles[aisleId] = read
	}
	if !read.ok {
		return "", false
	}
	return read.profile.ClassAt(level)
}

func (l *copyLayout) HandlingUnitOf(code string) (string, bool) {
	if l.err != nil {
		return "", false
	}
	read, seen := l.units[code]
	if !seen {
		unit, ok, err := l.slots.HandlingUnitOf(l.ctx, code)
		if err != nil {
			l.err = fmt.Errorf("read the handling unit of slot %s: %w", logSafe(code), err)
			return "", false
		}
		read = unitRead{unit, ok}
		if l.units == nil {
			l.units = map[string]unitRead{}
		}
		l.units[code] = read
	}
	return read.unit, read.ok
}
