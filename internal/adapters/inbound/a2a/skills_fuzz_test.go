package a2a

import (
	"context"
	"testing"
	"unicode"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// FuzzParseSkillRequest: any text part either becomes a request that names a skill, or a 400
// malformed-skill-request problem; never a panic, never a request without a skill.
func FuzzParseSkillRequest(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"skill":"backlog_status","arguments":{"processPath":"PICK"}}`, `{"skill":""}`, `{"skill":"x"} {}`, `{"skill":"x","extra":1}`, `[]`, `null`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		ec := &a2asrv.ExecutorContext{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(raw))}
		req, prob := parseSkillRequest(ec)
		switch {
		case prob == nil && req.Skill == "":
			t.Fatalf("parseSkillRequest(%q) accepted a request without a skill", raw)
		case prob != nil && prob.Status != 400:
			t.Fatalf("parseSkillRequest(%q) problem status %d, want 400", raw, prob.Status)
		}
	})
}

// FuzzCompleteTaskArgs: against an empty task store no argument document can complete a task:
// the answer is always a problem, and only ever 400 (bad arguments) or 404 (no such task),
// never the 500 internal-error fallback.
func FuzzCompleteTaskArgs(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"taskId":"t1","stationId":"s1"}`, `{"taskId":"t1","stationId":"s1","quantity":0}`,
		`{"taskId":"t1","stationId":"s1","quantity":2,"fromBin":" ","toBin":"B"}`, `{"taskId":" ","stationId":"s"}`, `{"taskId":"t","stationId":"s","quantity":1e400}`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		h := newHarness(t)
		done, prob := h.deps.completeTask(context.Background(), raw)
		if prob == nil {
			t.Fatalf("completeTask(%q) = %+v with no problem on an empty store", raw, done)
		}
		if prob.Status != 400 && prob.Status != 404 {
			t.Fatalf("completeTask(%q) status %d (%s), want 400 or 404", raw, prob.Status, prob.Detail)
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

// ecmaSpace is ECMA-262's \s taken from the specification, not from the implementation: WhiteSpace
// (TAB, VT, FF, ZWNBSP, any Zs code point) plus LineTerminator (LF, CR, LS, PS).
func ecmaSpace(r rune) bool {
	switch r {
	case '\t', '\v', '\f', '\ufeff', '\n', '\r', '\u2028', '\u2029':
		return true
	}
	return unicode.Is(unicode.Zs, r)
}

// TestIsBlankPerContractProp: a string is blank for the REST contract's `pattern: '\S'` exactly
// when every character is ECMA-262 white space, whatever Unicode spaces (U+00A0, U+FEFF,
// U+2000..200A, U+3000 ...) and look-alike non-spaces (U+200B, U+0085, U+180E) are mixed in.
func TestIsBlankPerContractProp(t *testing.T) {
	alphabet := rapid.OneOf(
		rapid.SampledFrom([]rune{' ', '\t', '\n', '\v', '\f', '\r', '\u00a0', '\ufeff', '\u1680', '\u2000', '\u200a',
			'\u2028', '\u2029', '\u202f', '\u205f', '\u3000', '\u200b', '\u0085', '\u180e', 'a', '0', '-'}),
		rapid.Rune(),
	)
	rapid.Check(t, func(t *rapid.T) {
		s := rapid.StringOfN(alphabet, 0, 6, -1).Draw(t, "s")
		want := true
		for _, r := range s {
			want = want && ecmaSpace(r)
		}
		if got := isBlankPerContract(s); got != want {
			t.Fatalf("isBlankPerContract(%q) = %v, want %v", s, got, want)
		}
	})
}
