package task_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// checkExactParse asserts the contract every string-enum parser shares: it accepts exactly the
// canonical constants (no trimming, no case folding) and returns them unchanged, so
// Parse(String(x)) == x; everything else is the zero value with the typed error.
func checkExactParse[T ~string](t *testing.T, name, s string, canonical []string, parse func(string) (T, error), want error) {
	t.Helper()
	got, err := parse(s)
	if slices.Contains(canonical, s) {
		if err != nil || string(got) != s {
			t.Fatalf("%s(%q) = %q, %v; want it accepted unchanged", name, s, got, err)
		}
		return
	}
	if got != "" || !errors.Is(err, want) {
		t.Fatalf("%s(%q) = %q, %v; want the zero value and %v", name, s, got, err, want)
	}
}

// FuzzParseEnums: every string parser of the task package accepts only its exact canonical
// constants; ParseOrderSite accepts exactly ^[A-Z0-9]*$ and echoes it.
func FuzzParseEnums(f *testing.F) {
	for _, s := range []string{"", "PICK", "pick", " PICK", "PENDING", "AwaitingContainer", "TRANSFER_PICK", "Assign", "URGENT", "SITE1", "site1", "A-1", "É"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		checkExactParse(t, "ParseType", s, []string{"PICK", "PACK", "SLAM", "REBIN", "DISPATCH", "ARRIVAL", "RELOCATE", "REPLENISH", "BREAK_CASE"}, task.ParseType, task.ErrUnknownType)
		checkExactParse(t, "ParseStatus", s, []string{"PENDING", "CLAIMED", "COMPLETED", "AwaitingContainer"}, task.ParseStatus, task.ErrUnknownStatus)
		checkExactParse(t, "ParseWorkKind", s, []string{"TRANSFER_PICK", "TRANSFER_DISPATCH", "TRANSFER_ARRIVAL"}, task.ParseWorkKind, task.ErrUnknownWorkKind)
		checkExactParse(t, "ParseRelocationKind", s, []string{string(task.RelocationKindRelocate), string(task.RelocationKindAssign), string(task.RelocationKindVacate)}, task.ParseRelocationKind, task.ErrUnknownRelocationKind)
		checkExactParse(t, "ParseReplenishmentPriority", s, []string{string(task.ReplenishmentPriorityNormal), string(task.ReplenishmentPriorityUrgent)}, task.ParseReplenishmentPriority, task.ErrUnknownReplenishmentPriority)

		site, err := task.ParseOrderSite(s)
		if isSiteCode(s) {
			if err != nil || site != s {
				t.Fatalf("ParseOrderSite(%q) = %q, %v; want it accepted unchanged", s, site, err)
			}
		} else if site != "" || !errors.Is(err, task.ErrInvalidOrderSite) {
			t.Fatalf("ParseOrderSite(%q) = %q, %v; want the zero value and ErrInvalidOrderSite", s, site, err)
		}
	})
}

func isSiteCode(s string) bool {
	for _, r := range s {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') {
			return false
		}
	}
	return true
}
