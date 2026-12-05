package materialflow

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// Problem fields come from a remote body: external input. Strip every
// control character before it reaches an error text the dispatcher logs or
// persists, so a crafted problem cannot forge a log line or inject terminal
// escapes (CodeQL go/log-injection).

// sanitizeLog drops every control rune (C0, DEL, C1, ESC, tab) and the
// Unicode line and paragraph separators U+2028 and U+2029.
func sanitizeLog(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
			return -1
		}
		return r
	}, s)
}

// bounded sanitizes s and cuts it to at most max bytes, on a rune boundary
// (the text is persisted, so it must stay valid UTF-8).
func bounded(s string, max int) string {
	s = sanitizeLog(s)
	if len(s) <= max {
		return s
	}
	cut := max
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
