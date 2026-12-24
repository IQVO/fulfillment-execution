package usecases_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// creator is one way a task is created; every one funnels through
// CreateTask.save, where the needs are derived.
type creator struct {
	name   string
	create func(t *testing.T, uc *usecases.CreateTask) (*task.Task, error)
}

func creators() []creator {
	cpt := shared.NewCPT(epoch.Add(time.Hour))
	pickCaps := shared.NewCapabilitySet("pick")
	pick := func(t *testing.T, bin string) *task.PickPlan {
		plan, err := task.NewPickPlan("SKU-1", 1, "EACH", "WH1", bin)
		if err != nil {
			t.Fatalf("pick plan: %v", err)
		}
		return &plan
	}
	repl := func(t *testing.T) task.ReplenishmentMove {
		m, err := task.NewReplenishmentMove("req-1", "SKU-1", locL06, locL01, 10, "NORMAL")
		if err != nil {
			t.Fatalf("move: %v", err)
		}
		return m
	}
	return []creator{
		{"Execute", func(t *testing.T, uc *usecases.CreateTask) (*task.Task, error) {
			return uc.Execute(context.Background(), task.Pick, cpt, "o-1", pickCaps, false, false)
		}},
		{"ExecuteTransfer", func(t *testing.T, uc *usecases.CreateTask) (*task.Task, error) {
			return uc.ExecuteTransfer(context.Background(), task.Pick, cpt, "o-1", pickCaps, false, false, nil)
		}},
		{"ExecuteRelease", func(t *testing.T, uc *usecases.CreateTask) (*task.Task, error) {
			return uc.ExecuteRelease(context.Background(), task.Pick, cpt, "o-1", pickCaps, false, false, "src-1", 1, nil)
		}},
		{"ExecuteReleaseWithPick", func(t *testing.T, uc *usecases.CreateTask) (*task.Task, error) {
			return uc.ExecuteReleaseWithPick(context.Background(), task.Pick, cpt, "o-1", pickCaps, false, false, "src-1", 1, nil, pick(t, locL06))
		}},
		{"ExecuteReleaseWithPickAtSite", func(t *testing.T, uc *usecases.CreateTask) (*task.Task, error) {
			return uc.ExecuteReleaseWithPickAtSite(context.Background(), task.Pick, cpt, "o-1", pickCaps, false, false, "src-1", 1, nil, pick(t, locL06), "WH1")
		}},
		{"ExecuteReleaseWithPickAtSiteFor", func(t *testing.T, uc *usecases.CreateTask) (*task.Task, error) {
			return uc.ExecuteReleaseWithPickAtSiteFor(context.Background(), task.Pick, cpt, "o-1", pickCaps, false, false, "src-1", 1, nil, pick(t, locL06), "WH1", usecases.TransportInput{})
		}},
		{"ExecuteCaseBreak", func(t *testing.T, uc *usecases.CreateTask) (*task.Task, error) {
			b, err := task.NewCaseBreak("LPN-1", "SKU-1", locL06, "pick-1")
			if err != nil {
				t.Fatalf("break: %v", err)
			}
			return uc.ExecuteCaseBreak(context.Background(), cpt, "o-1", shared.NewCapabilitySet("break"), b)
		}},
		{"ExecuteRelocation", func(t *testing.T, uc *usecases.CreateTask) (*task.Task, error) {
			m, err := task.NewRelocationMove("plan-1", 1, "Relocate", "SKU-1", locL06, locL01)
			if err != nil {
				t.Fatalf("move: %v", err)
			}
			return uc.ExecuteRelocation(context.Background(), cpt, "o-1", shared.NewCapabilitySet("relocate"), m)
		}},
		{"ExecuteReplenishment", func(t *testing.T, uc *usecases.CreateTask) (*task.Task, error) {
			return uc.ExecuteReplenishment(context.Background(), cpt, "o-1", shared.NewCapabilitySet("replenish"), repl(t))
		}},
		{"ExecuteReplenishmentFor", func(t *testing.T, uc *usecases.CreateTask) (*task.Task, error) {
			return uc.ExecuteReplenishmentFor(context.Background(), cpt, "o-1", shared.NewCapabilitySet("replenish"), repl(t), usecases.TransportInput{})
		}},
	}
}

type creationRun struct {
	uc  *usecases.CreateTask
	h   *harness
	err error
	tk  *task.Task
}

func runCreator(t *testing.T, c creator, needs *usecases.NeedsDeriver) creationRun {
	t.Helper()
	h := newHarness()
	uc := &usecases.CreateTask{Tasks: h.tasks, Publisher: h.publisher, Clock: h.clock, NewId: idSeq("t"), Needs: needs}
	tk, err := c.create(t, uc)
	return creationRun{uc: uc, h: h, err: err, tk: tk}
}

// Legacy unchanged, for every creator: with the policy off, with no deriver,
// and with the policy on or shadow over EMPTY copies, the task carries the
// capabilities of its path and exactly the same events are published.
func TestCreateTask_LegacyUnchangedForEveryCreator(t *testing.T) {
	for _, c := range creators() {
		t.Run(c.name, func(t *testing.T) {
			base := runCreator(t, c, nil)
			if base.err != nil {
				t.Fatalf("baseline: %v", base.err)
			}
			variants := map[string]*usecases.NeedsDeriver{
				"off with a layout that panics when read": {Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOff}, Aisles: panicLookups{}, Slots: panicLookups{}},
				"zero policy":              {Aisles: panicLookups{}, Slots: panicLookups{}},
				"shadow over empty copies": deriver(usecases.EquipmentShadow, newCountingLayout(), nil),
				"on over empty copies":     deriver(usecases.EquipmentOn, newCountingLayout(), nil),
			}
			for name, d := range variants {
				got := runCreator(t, c, d)
				if got.err != nil {
					t.Fatalf("%s: %v", name, got.err)
				}
				if !slices.Equal(got.tk.RequiredCapabilityNames(), base.tk.RequiredCapabilityNames()) {
					t.Errorf("%s: capabilities %v, want %v", name, got.tk.RequiredCapabilityNames(), base.tk.RequiredCapabilityNames())
				}
				if !reflect.DeepEqual(got.h.publisher.Events(), base.h.publisher.Events()) {
					t.Errorf("%s: published %v, want %v", name, got.h.publisher.Events(), base.h.publisher.Events())
				}
			}
		})
	}
}

// The policy on, one aisle profile and one pallet slot: the located creators
// stamp the needs on the row, the other task stays as it is.
func TestCreateTask_OnStampsTheNeedsOnTheSavedRow(t *testing.T) {
	want := map[string][]string{
		"ExecuteReleaseWithPick":          {"access:LIFT_HIGH", "pick"},
		"ExecuteReleaseWithPickAtSite":    {"access:LIFT_HIGH", "pick"},
		"ExecuteReleaseWithPickAtSiteFor": {"access:LIFT_HIGH", "pick"},
		"ExecuteCaseBreak":                {"access:LIFT_HIGH", "break"},
		"ExecuteRelocation":               {"access:LIFT_HIGH", "hu:pallet", "relocate"},
		"ExecuteReplenishment":            {"access:LIFT_HIGH", "hu:pallet", "replenish"},
		"ExecuteReplenishmentFor":         {"access:LIFT_HIGH", "hu:pallet", "replenish"},
		// Made without a pick plan or a move: no location, so legacy by construction.
		"Execute":         {"pick"},
		"ExecuteTransfer": {"pick"},
		"ExecuteRelease":  {"pick"},
	}
	for _, c := range creators() {
		t.Run(c.name, func(t *testing.T) {
			run := runCreator(t, c, deriver(usecases.EquipmentOn, highBayLayout(t), nil))
			if run.err != nil {
				t.Fatalf("create: %v", run.err)
			}
			saved, err := run.h.tasks.FindById(context.Background(), run.tk.Id())
			if err != nil || saved == nil {
				t.Fatalf("saved task: %v %v", saved, err)
			}
			if got := saved.RequiredCapabilityNames(); !slices.Equal(got, want[c.name]) {
				t.Fatalf("saved capabilities = %v, want %v", got, want[c.name])
			}
			if got := publishedNames(run.h.publisher); !slices.Equal(got, []string{"TaskCreated", "TaskAvailable"}) {
				t.Fatalf("events = %v", got)
			}
		})
	}
}

func TestCreateTask_ShadowStampsNothingAndCounts(t *testing.T) {
	obs := &recordingNeedsObserver{}
	for _, c := range creators() {
		run := runCreator(t, c, deriver(usecases.EquipmentShadow, highBayLayout(t), obs))
		if run.err != nil {
			t.Fatalf("%s: %v", c.name, run.err)
		}
		base := runCreator(t, c, nil)
		if !slices.Equal(run.tk.RequiredCapabilityNames(), base.tk.RequiredCapabilityNames()) {
			t.Errorf("%s: shadow stamped %v", c.name, run.tk.RequiredCapabilityNames())
		}
	}
	for _, want := range []string{"PICK access:LIFT_HIGH", "BREAK_CASE access:LIFT_HIGH", "RELOCATE hu:pallet", "REPLENISH hu:pallet"} {
		if !slices.Contains(obs.derived, want) {
			t.Errorf("shadow did not count %q: %v", want, obs.derived)
		}
	}
}

// A copy read error fails the creation: nothing is saved and nothing is
// published, so the WorkReleased that asked for it is retried.
func TestCreateTask_AReadErrorFailsTheCreationAndSavesNothing(t *testing.T) {
	boom := errors.New("copy unreadable")
	for _, c := range creators() {
		if c.name == "Execute" || c.name == "ExecuteTransfer" || c.name == "ExecuteRelease" {
			continue // no location: nothing to read
		}
		t.Run(c.name, func(t *testing.T) {
			l := highBayLayout(t)
			l.aisleErr = boom
			run := runCreator(t, c, deriver(usecases.EquipmentOn, l, nil))
			if !errors.Is(run.err, boom) {
				t.Fatalf("create = %v, want the read error", run.err)
			}
			if n := len(run.h.publisher.Events()); n != 0 {
				t.Fatalf("%d events published by a failed creation", n)
			}
			if all, _ := run.h.tasks.FindByOrderRef(context.Background(), "o-1"); len(all) != 0 {
				t.Fatalf("a failed creation saved %d task(s)", len(all))
			}
		})
	}
}

// The WorkReleased consumer path: the failed creation rolls the
// processed-event mark back, so the same event applies once the copy reads
// again, and exactly one task results.
func TestCreateTask_ARetriedWorkReleasedCreatesOneTaskOnceTheCopyReads(t *testing.T) {
	f := newReplenishFixtureWithNeeds(t)
	l := highBayLayout(t)
	l.aisleErr = errors.New("copy unreadable")
	f.create.Needs = deriver(usecases.EquipmentOn, l, nil)

	move, err := task.NewReplenishmentMove("req-9", "SKU-1", locL06, locL01, 24, "NORMAL")
	if err != nil {
		t.Fatalf("move: %v", err)
	}
	req := replenishRequest("evt-rep-1", &move)
	if err := f.apply.Execute(context.Background(), req); err == nil {
		t.Fatal("the release must fail while the copy cannot be read")
	}
	if all, _ := f.tasks.FindByOrderRef(context.Background(), shared.OrderRef(req.WorkUnitId)); len(all) != 0 {
		t.Fatalf("a failed release created %d task(s)", len(all))
	}
	l.aisleErr = nil
	if err := f.apply.Execute(context.Background(), req); err != nil {
		t.Fatalf("retry: %v", err)
	}
	all, _ := f.tasks.FindByOrderRef(context.Background(), shared.OrderRef(req.WorkUnitId))
	if len(all) != 1 {
		t.Fatalf("retry created %d tasks, want 1", len(all))
	}
	if got := all[0].RequiredCapabilityNames(); !slices.Equal(got, []string{"access:LIFT_HIGH", "hu:pallet", "replenish"}) {
		t.Fatalf("capabilities after the retry = %v", got)
	}
}

type needsReplenishFixture struct {
	tasks  *memory.TaskRepo
	create *usecases.CreateTask
	apply  *usecases.ApplyWorkReleased
}

func newReplenishFixtureWithNeeds(t *testing.T) needsReplenishFixture {
	t.Helper()
	tasks := memory.NewTaskRepo()
	create := &usecases.CreateTask{Tasks: tasks, Publisher: events.NewBufferedPublisher(), Clock: memory.NewFixedClock(epoch), NewId: fixedTaskId("rep")}
	apply := &usecases.ApplyWorkReleased{CreateTask: create, Processed: memory.NewProcessedEventsRepo(), Catalogue: replenishCatalogue()}
	return needsReplenishFixture{tasks: tasks, create: create, apply: apply}
}

// Needs are frozen at creation: a profile declared after the task exists does
// not change it, a profile cleared later does not take the needs away, and a
// task created afterwards sees the new fact.
func TestCreateTask_NeedsAreFrozenAtCreation(t *testing.T) {
	layout := newCountingLayout()
	h := newHarness()
	uc := &usecases.CreateTask{Tasks: h.tasks, Publisher: h.publisher, Clock: h.clock, NewId: idSeq("t"), Needs: deriver(usecases.EquipmentOn, layout, nil)}
	plan, _ := task.NewPickPlan("SKU-1", 1, "EACH", "WH1", locL06)
	create := func(order string) *task.Task {
		tk, err := uc.ExecuteReleaseWithPickAtSite(context.Background(), task.Pick, shared.NewCPT(epoch.Add(time.Hour)), shared.OrderRef(order), shared.NewCapabilitySet("pick"), false, false, "", 0, nil, &plan, "WH1")
		if err != nil {
			t.Fatalf("create %s: %v", order, err)
		}
		return tk
	}

	before := create("o-before") // the profile is not declared yet
	layout.declare(t, highAisle, "", map[string]string{"06": "LIFT_HIGH"})
	after := create("o-after")

	reread := func(tk *task.Task) []string {
		saved, err := h.tasks.FindById(context.Background(), tk.Id())
		if err != nil || saved == nil {
			t.Fatalf("reread %s: %v", tk.Id(), err)
		}
		return saved.RequiredCapabilityNames()
	}
	if got := reread(before); !slices.Equal(got, []string{"pick"}) {
		t.Errorf("a profile declared after creation changed the task: %v", got)
	}
	if got := reread(after); !slices.Equal(got, []string{"access:LIFT_HIGH", "pick"}) {
		t.Errorf("a task created after the declaration = %v", got)
	}

	layout.declare(t, highAisle, "", nil) // cleared
	if got := reread(after); !slices.Equal(got, []string{"access:LIFT_HIGH", "pick"}) {
		t.Errorf("a profile cleared after creation took the need away: %v", got)
	}
}

// The needs are stamped while the task is still Pending: with the transport
// edge live the same creation moves it to AwaitingContainer, and it still
// carries its needs.
func TestCreateTask_NeedsAreStampedBeforeTheTransportEdgeMovesTheTask(t *testing.T) {
	f := newTransportFixture(usecases.TransportModeHTTP)
	l := newCountingLayout()
	l.declare(t, "WH1-AUTO-ASRS-ASRS1", "", map[string]string{"14": "LIFT_HIGH"}) // asrsSlot is level 14
	f.create.Needs = deriver(usecases.EquipmentOn, l, nil)

	tk := f.release(t, replReq("evt-1", asrsMove(t, "NORMAL"), usecases.TransportInput{ContainerID: "TOTE-1", Destination: replDest}))
	if tk.Status() != task.AwaitingContainer {
		t.Fatalf("status = %s, want AwaitingContainer", tk.Status())
	}
	if got := tk.RequiredCapabilityNames(); !slices.Equal(got, []string{"access:LIFT_HIGH", "replenish"}) {
		t.Fatalf("capabilities = %v", got)
	}
	if n := len(f.commands.All()); n != 1 {
		t.Fatalf("transport commands = %d, want 1", n)
	}
}
