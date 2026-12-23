package task_test

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

const (
	locHigh = "WH1-STOR-AMB-A07-03-06-B"
	locLow  = "WH1-STOR-AMB-A07-03-01-A"
)

func needsCPT() shared.CPT { return shared.NewCPT(now.Add(time.Hour)) }

func TestNeedLocations(t *testing.T) {
	pick, err := task.NewPickPlan("SKU-1", 2, "EACH", "WH1", locHigh)
	if err != nil {
		t.Fatal(err)
	}
	noFace, err := task.NewPickPlan("SKU-1", 2, "EACH", "WH1", "")
	if err != nil {
		t.Fatal(err)
	}
	brk, err := task.NewCaseBreak("003400000000000017", "SKU-1", locLow, "k1")
	if err != nil {
		t.Fatal(err)
	}
	assign := mustMove(t, "Assign", "", locHigh)
	vacate := mustMove(t, "Vacate", locHigh, "")
	reloc := mustMove(t, "Relocate", locHigh, locLow)
	repl, err := task.NewReplenishmentMove("req-9", "SKU-1", locHigh, locLow, 24, "NORMAL")
	if err != nil {
		t.Fatal(err)
	}
	caps := shared.NewCapabilitySet("pick")

	tests := []struct {
		name string
		tk   *task.Task
		want []string
	}{
		{"pick face", task.New("p", task.Pick, needsCPT(), "o", caps, false, false).WithPickPlan(&pick, 0), []string{locHigh}},
		{"pick without a face", task.New("p", task.Pick, needsCPT(), "o", caps, false, false).WithPickPlan(&noFace, 0), nil},
		{"pick without a plan (REST created)", task.New("p", task.Pick, needsCPT(), "o", caps, false, false), nil},
		{"relocate both bins", task.NewRelocationTask("r", needsCPT(), "o", caps, reloc), []string{locHigh, locLow}},
		{"relocate assign leaves the source open", task.NewRelocationTask("r", needsCPT(), "o", caps, assign), []string{locHigh}},
		{"relocate vacate leaves the destination open", task.NewRelocationTask("r", needsCPT(), "o", caps, vacate), []string{locHigh}},
		{"replenish both bins", task.NewReplenishmentTask("r", needsCPT(), "o", caps, repl), []string{locHigh, locLow}},
		{"break case loose bin", task.NewCaseBreakTask("b", needsCPT(), "o", caps, brk), []string{locLow}},
		{"pack", task.New("k", task.Pack, needsCPT(), "o", caps, false, false), nil},
		{"slam", task.New("s", task.Slam, needsCPT(), "o", caps, false, false), nil},
		{"rebin", task.New("r", task.Rebin, needsCPT(), "o", caps, false, false), nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.tk.NeedLocations()
			if len(got) == 0 && len(tt.want) == 0 {
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("NeedLocations() = %v, want %v", got, tt.want)
			}
		})
	}
}

// NeedLocations must not widen Placement (it gates TaskAvailable): a BREAK_CASE task still has none.
func TestNeedLocations_DoesNotChangePlacement(t *testing.T) {
	brk, _ := task.NewCaseBreak("003400000000000017", "SKU-1", locLow, "k1")
	tk := task.NewCaseBreakTask("b", needsCPT(), "o", shared.NewCapabilitySet("break"), brk)
	if got := tk.NeedLocations(); len(got) != 1 {
		t.Fatalf("NeedLocations() = %v", got)
	}
	if _, ok := tk.Placement(); ok {
		t.Fatal("Placement() must stay false for a BREAK_CASE task")
	}
}

func TestAddRequiredCapabilities_AddsNamespacedNeedsKeepsPath(t *testing.T) {
	path := shared.NewCapabilitySet("pick")
	tk := task.New("p", task.Pick, needsCPT(), "o", path, false, false)

	err := tk.AddRequiredCapabilities(shared.NewCapabilitySet("access:LIFT_HIGH", "hu:pallet"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"access:LIFT_HIGH", "hu:pallet", "pick"}
	if got := tk.RequiredCapabilityNames(); !reflect.DeepEqual(got, want) {
		t.Fatalf("RequiredCapabilityNames() = %v, want %v", got, want)
	}
	if len(path) != 1 {
		t.Fatalf("the caller's set was mutated: %v", path)
	}
	if tk.RequiredCapabilities().HasAll(shared.NewCapabilitySet("access:LIFT_HIGH")) != true {
		t.Fatal("the task must now require access:LIFT_HIGH")
	}
}

func TestAddRequiredCapabilities_EmptyIsANoOpEvenWhenNotPending(t *testing.T) {
	tk := task.New("p", task.Pick, needsCPT(), "o", shared.NewCapabilitySet("pick"), false, false)
	if err := tk.Claim("s1", shared.NewCapabilitySet("pick"), now, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := tk.AddRequiredCapabilities(nil); err != nil {
		t.Fatalf("nil set: %v", err)
	}
	if err := tk.AddRequiredCapabilities(shared.NewCapabilitySet()); err != nil {
		t.Fatalf("empty set: %v", err)
	}
}

func TestAddRequiredCapabilities_NilRequiredSetIsAccepted(t *testing.T) {
	tk := task.New("p", task.Pick, needsCPT(), "o", nil, false, false)
	if err := tk.AddRequiredCapabilities(shared.NewCapabilitySet("access:STEP")); err != nil {
		t.Fatal(err)
	}
	if got := tk.RequiredCapabilityNames(); !reflect.DeepEqual(got, []string{"access:STEP"}) {
		t.Fatalf("got %v", got)
	}
}

func TestAddRequiredCapabilities_RefusesAPathCapability(t *testing.T) {
	tk := task.New("p", task.Pick, needsCPT(), "o", shared.NewCapabilitySet("pick"), false, false)
	for _, c := range []shared.Capability{"hazmat", "access:", "Access:VNA", "pick"} {
		err := tk.AddRequiredCapabilities(shared.NewCapabilitySet("access:VNA", c))
		if !errors.Is(err, task.ErrNotEquipmentNeed) {
			t.Fatalf("%q: err = %v, want ErrNotEquipmentNeed", c, err)
		}
		if got := tk.RequiredCapabilityNames(); !reflect.DeepEqual(got, []string{"pick"}) {
			t.Fatalf("%q: a refused add must change nothing, got %v", c, got)
		}
	}
}

func TestAddRequiredCapabilities_FrozenOnceNotPending(t *testing.T) {
	needs := shared.NewCapabilitySet("access:LIFT_HIGH")
	claimed := task.New("p", task.Pick, needsCPT(), "o", shared.NewCapabilitySet("pick"), false, false)
	if err := claimed.Claim("s1", shared.NewCapabilitySet("pick"), now, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := claimed.AddRequiredCapabilities(needs); !errors.Is(err, task.ErrNeedsFrozen) {
		t.Fatalf("claimed: err = %v, want ErrNeedsFrozen", err)
	}
	if claimed.RequiredCapabilities().Contains("access:LIFT_HIGH") {
		t.Fatal("a refused add must change nothing")
	}

	done := task.New("q", task.Pack, needsCPT(), "o", shared.NewCapabilitySet("pack"), false, false)
	if err := done.Claim("s1", shared.NewCapabilitySet("pack"), now, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := done.Complete("s1", now); err != nil {
		t.Fatal(err)
	}
	if err := done.AddRequiredCapabilities(needs); !errors.Is(err, task.ErrNeedsFrozen) {
		t.Fatalf("completed: err = %v, want ErrNeedsFrozen", err)
	}
}

func TestAddRequiredCapabilities_AwaitingContainerIsNotPending(t *testing.T) {
	tk := task.New("p", task.Pick, needsCPT(), "o", shared.NewCapabilitySet("pick"), false, false).
		WithTransport(task.Transport{State: task.TransportRequested, ContainerID: "TOTE-1", Attempt: 1})
	if err := tk.EnterAwaitingContainer(); err != nil {
		t.Fatal(err)
	}
	if err := tk.AddRequiredCapabilities(shared.NewCapabilitySet("hu:pallet")); !errors.Is(err, task.ErrNeedsFrozen) {
		t.Fatalf("err = %v, want ErrNeedsFrozen", err)
	}
}
