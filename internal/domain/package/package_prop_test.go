package pack_test

import (
	"errors"
	"testing"

	"pgregory.net/rapid"

	pack "github.com/claudioed/fulfillment-execution/internal/domain/package"
)

// TestSegregationMatrixSymmetricProp: incompatibility between two DOT hazard classes does not
// depend on which one was scanned first, and anything outside 1..9 (no class, unknown class)
// is never incompatible with anything.
func TestSegregationMatrixSymmetricProp(t *testing.T) {
	if err := pack.ValidateSegregationMatrix(); err != nil {
		t.Fatal(err)
	}
	rapid.Check(t, func(t *rapid.T) {
		a, b := rapid.IntRange(-3, 12).Draw(t, "a"), rapid.IntRange(-3, 12).Draw(t, "b")
		if pack.IsSegregationIncompatible(a, b) != pack.IsSegregationIncompatible(b, a) {
			t.Fatalf("incompatibility of %d and %d is not symmetric", a, b)
		}
		if (a < 1 || a > 9 || b < 1 || b > 9) && pack.IsSegregationIncompatible(a, b) {
			t.Fatalf("%d and %d are flagged incompatible but one is not a DOT class", a, b)
		}
	})
}

// FuzzParseStatus: only the four canonical statuses are accepted and returned unchanged.
func FuzzParseStatus(f *testing.F) {
	for _, s := range []string{"", "OPEN", "open", "SEALED", "LABELED", "DIVERTED", " OPEN"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		st, err := pack.ParseStatus(s)
		ok := s == "OPEN" || s == "SEALED" || s == "LABELED" || s == "DIVERTED"
		if (err == nil) != ok || (err == nil && string(st) != s) || (err != nil && (st != "" || !errors.Is(err, pack.ErrUnknownStatus))) {
			t.Fatalf("ParseStatus(%q) = %q, %v", s, st, err)
		}
	})
}
