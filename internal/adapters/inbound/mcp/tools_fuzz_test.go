package mcp

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// FuzzCompleteTaskArgs: against an empty task store no tool argument can complete a task. A
// well-formed call (both ids set, quantity not negative) reaches the use case and is refused as
// "task not found"; everything else is refused before it. Never a panic, never a success.
func FuzzCompleteTaskArgs(f *testing.F) {
	f.Add("t1", "s1", 0, "", "")
	f.Add("", "s1", 1, "A", "B")
	f.Add("t1", "", 1, "", "")
	f.Add("t1", "s1", -1, "", "")
	f.Add("t1", "s1", 1<<62, " ", "\u00a0")
	f.Fuzz(func(t *testing.T, taskId, stationId string, qty int, fromBin, toBin string) {
		h := newHarness(t)
		out, err := h.deps.completeTask(context.Background(), completeTaskInput{TaskId: taskId, StationId: stationId, Quantity: qty, FromBin: fromBin, ToBin: toBin})
		if err == nil {
			t.Fatalf("completeTask completed on an empty store: %+v", out)
		}
		reachesUseCase := taskId != "" && stationId != "" && qty >= 0
		if got := errors.Is(err, usecases.ErrTaskNotFound); got != reachesUseCase {
			t.Fatalf("completeTask(%q,%q,%d) err %v: task-not-found = %v, want %v", taskId, stationId, qty, err, got, reachesUseCase)
		}
	})
}

// FuzzParseProcessPath: an accepted path is one of the six queue paths and round-trips; every
// other string is refused with the zero value.
func FuzzParseProcessPath(f *testing.F) {
	for _, s := range []string{"", "PICK", "pick", "PACK ", "DISPATCH", "BREAK_CASE", "RELOCATE", "REBIN"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		got, err := parseProcessPath(s)
		if err != nil {
			if got != "" {
				t.Fatalf("parseProcessPath(%q) = %q with error %v", s, got, err)
			}
			return
		}
		if string(got) != s {
			t.Fatalf("parseProcessPath(%q) = %q, want the same string back", s, got)
		}
		switch got {
		case task.Pick, task.Pack, task.Slam, task.Relocate, task.Replenish, task.BreakCase:
		default:
			t.Fatalf("parseProcessPath accepted %q, which is not a queue path", s)
		}
	})
}

// FuzzFindClaimableWorkPath: the queue read tool refuses exactly the strings parseProcessPath
// refuses, and on an empty store answers an accepted one with zero candidates and no best task.
func FuzzFindClaimableWorkPath(f *testing.F) {
	for _, s := range []string{"", "PICK", "pick", "SLAM", "DISPATCH"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		h := newHarness(t)
		out, err := h.deps.findClaimableWork(context.Background(), findClaimableInput{ProcessPath: s})
		_, perr := parseProcessPath(s)
		if (err == nil) != (perr == nil) {
			t.Fatalf("findClaimableWork(%q) err %v but parseProcessPath err %v", s, err, perr)
		}
		if err == nil && (out.CandidateCount != 0 || out.Best != nil || out.ProcessPath != s) {
			t.Fatalf("findClaimableWork(%q) on an empty store = %+v", s, out)
		}
	})
}
