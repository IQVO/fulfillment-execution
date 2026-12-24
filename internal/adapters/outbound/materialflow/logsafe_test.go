package materialflow

import (
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// The sanitiser strips every control rune (C0, C1, ESC, U+2028, U+2029) (M4).
func TestSanitizeLogStripsEveryControlRune(t *testing.T) {
	for name, in := range map[string]string{
		"crlf":    "a\r\nFORGED level=ERROR",
		"esc":     "a\x1b[31mred",
		"c0":      "a\x00\x07\x08\x0b\x0c\x7fb",
		"c1":      "a\u0085\u009bb",
		"line":    "a\u2028b\u2029c",
		"mixed":   "a\r\nFORGED level=ERROR \u2028 \x1b[31m",
		"tabbed":  "a\tb",
		"unicode": "olá é ü",
	} {
		got := sanitizeLog(in)
		for _, r := range got {
			if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
				t.Errorf("%s: control rune %U survives in %q", name, r, got)
			}
		}
		if !utf8.ValidString(got) {
			t.Errorf("%s: invalid UTF-8 %q", name, got)
		}
	}
	if got := sanitizeLog("olá é ü"); got != "olá é ü" {
		t.Errorf("printable text changed: %q", got)
	}
}

// The length cut lands on a rune boundary, never inside a multi-byte rune (M4).
func TestBoundedCutsOnARuneBoundary(t *testing.T) {
	in := strings.Repeat("a", 127) + "é" // 129 bytes, the rune straddles byte 128
	got := bounded(in, 128)
	if !utf8.ValidString(got) {
		t.Fatalf("cut inside a rune: %q", got)
	}
	if len(got) > 128 {
		t.Fatalf("len %d > 128", len(got))
	}
	if got != strings.Repeat("a", 127) {
		t.Fatalf("got %q, want the 127 ASCII bytes", got)
	}
	if got := bounded("é", 1); got != "" {
		t.Fatalf("max 1 over a 2-byte rune: %q", got)
	}
}
