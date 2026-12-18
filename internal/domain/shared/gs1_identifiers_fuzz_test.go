package shared_test

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared/gs1"
)

// assertCanonicalGTIN: an accepted GTIN came from 8, 12, 13 or 14 non-zero digits with a valid
// check digit, has the 14-digit form that keeps those digits under the zero left-padding, and
// re-parses to itself.
func assertCanonicalGTIN(t *testing.T, s string, g gs1.GTIN) {
	t.Helper()
	n, out := len(s), g.String()
	validInput := (n == 8 || n == 12 || n == 13 || n == 14) && gs1PropAllDigits(s) && gs1.ValidMod10(s) && strings.Trim(s, "0") != ""
	again, err := gs1.ParseGTIN(out)
	if !validInput || len(out) != 14 || !strings.HasSuffix(out, s) || err != nil || again != g {
		t.Fatalf("ParseGTIN(%q) = %q is not a canonical, stable 14-digit form (valid input %v, reparse %v, %v)", s, out, validInput, again, err)
	}
}

// assertFixedLengthIdentifier: a GLN/SSCC parser accepts exactly `length` ASCII digits with a valid
// check digit, echoes them, and returns the zero value on refusal.
func assertFixedLengthIdentifier(t *testing.T, name, s string, length int, parse func(string) (fmt.Stringer, bool, error)) {
	t.Helper()
	v, isZero, err := parse(s)
	want := len(s) == length && gs1PropAllDigits(s) && gs1.ValidMod10(s)
	switch {
	case (err == nil) != want:
		t.Fatalf("%s(%q) = %v, %v; accepted should be %v", name, s, v, err, want)
	case err == nil && v.String() != s:
		t.Fatalf("%s(%q) = %q, want the same digits", name, s, v)
	case err != nil && !isZero:
		t.Fatalf("%s(%q) returned %v with error %v", name, s, v, err)
	}
}

// FuzzParseIdentifiers: whatever string arrives, the GTIN/GLN/SSCC parsers never panic; an
// accepted one is canonical with a valid check digit and re-parses to the same value; a refused
// one is the zero value with the typed error.
func FuzzParseIdentifiers(f *testing.F) {
	for _, s := range []string{"", "0", "40063813", "4006381333931", "04006381333931", "00000000", "0000000000000", "376104250021234569", "123456784", "12345678905", "123456789012", "12345678901234567890", " 4006381333931", "40063813339\uff131"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		g, err := gs1.ParseGTIN(s)
		if err != nil {
			if !g.IsZero() || !errors.Is(err, gs1.ErrInvalidGTIN) {
				t.Fatalf("ParseGTIN(%q) = %+v, %v", s, g, err)
			}
		} else {
			assertCanonicalGTIN(t, s, g)
		}
		assertFixedLengthIdentifier(t, "ParseGLN", s, 13, func(s string) (fmt.Stringer, bool, error) { v, err := gs1.ParseGLN(s); return v, v.IsZero(), err })
		assertFixedLengthIdentifier(t, "ParseSSCC", s, 18, func(s string) (fmt.Stringer, bool, error) { v, err := gs1.ParseSSCC(s); return v, v.IsZero(), err })
	})
}

// TestMod10DetectsSingleDigitErrorsProp: the check digit exists to catch typos, so every valid
// identifier turns invalid when any one digit is changed (mod-10 GS1 weights 1 and 3 are both
// coprime to 10), while appending the computed check digit always yields a valid one.
func TestMod10DetectsSingleDigitErrorsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		payload := rapid.StringOfN(rapid.RuneFrom([]rune("0123456789")), 7, 7, -1).Draw(t, "payload")
		gtin, err := gs1.NewGTIN(payload)
		if err == nil {
			assertSingleDigitTypoRejected(t, gtin.String(), func(s string) bool { _, err := gs1.ParseGTIN(s); return err == nil })
		}
		sscc, err := gs1.NewSSCC(payload + payload + payload[:3])
		if err != nil {
			t.Fatalf("gs1.NewSSCC(%q): %v", payload+payload+payload[:3], err)
		}
		assertSingleDigitTypoRejected(t, sscc.String(), func(s string) bool { _, err := gs1.ParseSSCC(s); return err == nil })
		back, err := gs1.ParseSSCC(sscc.String())
		if err != nil || back != sscc {
			t.Fatalf("SSCC %q does not round-trip: %v %v", sscc, back, err)
		}
	})
}

func assertSingleDigitTypoRejected(t *rapid.T, valid string, accepts func(string) bool) {
	t.Helper()
	if !accepts(valid) {
		t.Fatalf("%q was built valid but is refused", valid)
	}
	pos := rapid.IntRange(0, len(valid)-1).Draw(t, "pos")
	delta := rapid.IntRange(1, 9).Draw(t, "delta")
	d, _ := strconv.Atoi(valid[pos : pos+1])
	typo := valid[:pos] + strconv.Itoa((d+delta)%10) + valid[pos+1:]
	if accepts(typo) {
		t.Fatalf("%q (a one-digit typo of %q at %d) is accepted", typo, valid, pos)
	}
}

func gs1PropAllDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
