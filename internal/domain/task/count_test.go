package task_test

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

func TestNewCountWork(t *testing.T) {
	w, err := task.NewCountWork(" ct-1 ", " BIN-1 ", " ", " MANUAL ")
	if err != nil || w != (task.CountWork{CountTaskId: "ct-1", Bin: "BIN-1", Reason: "MANUAL"}) {
		t.Fatalf("work = %+v, %v", w, err)
	}
	long := strings.Repeat("x", task.MaxCountTaskIdLen+1)
	for _, c := range [][2]string{{"", "BIN-1"}, {long, "BIN-1"}, {"ct-1", " "}} {
		if _, err := task.NewCountWork(c[0], c[1], "", ""); !errors.Is(err, task.ErrInvalidCountWork) {
			t.Errorf("NewCountWork(%.10q, %q) = %v, want ErrInvalidCountWork", c[0], c[1], err)
		}
	}
}

func TestCompleteCount(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	n := func(v int) *int { return &v }
	claimed := func() *task.Task {
		tk := task.NewCountTask("t-1", shared.NewCPT(now.Add(time.Hour)), "count-ct-1", shared.NewCapabilitySet(), task.CountWork{CountTaskId: "ct-1", Bin: "BIN-1"})
		if err := tk.Claim("s-1", shared.NewCapabilitySet(), now, time.Minute); err != nil {
			t.Fatal(err)
		}
		return tk
	}

	if err := claimed().Complete("s-1", now); !errors.Is(err, task.ErrCountConfirmationRequired) {
		t.Errorf("plain Complete = %v", err)
	}
	if err := claimed().CompleteCount("s-2", now, task.RelocationConfirmation{CountedQuantity: n(1)}); !errors.Is(err, task.ErrNotOwner) {
		t.Errorf("another station = %v", err)
	}
	if err := claimed().CompleteCount("s-1", now, task.RelocationConfirmation{FromBin: "BIN-1"}); !errors.Is(err, task.ErrCountConfirmationRequired) {
		t.Errorf("no quantity = %v", err)
	}
	for _, c := range []task.RelocationConfirmation{
		{CountedQuantity: n(-1)},
		{CountedQuantity: n(math.MaxInt32 + 1)},
		{CountedQuantity: n(1), Quantity: 1},
		{CountedQuantity: n(1), ToBin: "BIN-1"},
		{CountedQuantity: n(1), FromBin: "BIN-2"},
	} {
		tk := claimed()
		if err := tk.CompleteCount("s-1", now, c); !errors.Is(err, task.ErrInvalidCountConfirmation) || tk.Status() != task.Claimed || tk.CountedQuantity() != nil {
			t.Errorf("%+v = %v, status %s", c, err, tk.Status())
		}
	}
	tk := claimed()
	if err := tk.CompleteCount("s-1", now, task.RelocationConfirmation{CountedQuantity: n(0), FromBin: " BIN-1 "}); err != nil {
		t.Fatal(err)
	}
	if got := tk.CountedQuantity(); got == nil || *got != 0 || tk.Status() != task.Completed {
		t.Fatalf("counted = %v, status %s", got, tk.Status())
	}
}
