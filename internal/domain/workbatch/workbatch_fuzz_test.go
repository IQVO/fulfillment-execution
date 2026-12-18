package workbatch_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/domain/workbatch"
)

// checkExactParse: a parser accepts exactly the canonical constants and returns them unchanged;
// everything else is the zero value with the typed error.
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

// FuzzParseStatuses: both parsers accept only their exact canonical constants.
func FuzzParseStatuses(f *testing.F) {
	for _, s := range []string{"", "OPEN", "open", "COMPLETED", "ABANDONED", "DETACHED", " OPEN", "OPEN\x00"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		checkExactParse(t, "ParseStatus", s, []string{"OPEN", "COMPLETED", "ABANDONED"}, workbatch.ParseStatus, workbatch.ErrUnknownStatus)
		checkExactParse(t, "ParseMemberState", s, []string{"OPEN", "COMPLETED", "DETACHED"}, workbatch.ParseMemberState, workbatch.ErrUnknownMemberState)
	})
}
