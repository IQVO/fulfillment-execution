package materialflow

import "strings"

// Problem fields come from a remote body: external input. Strip CR and LF
// before they reach an error text the dispatcher logs, so a crafted problem
// cannot forge a log line (CodeQL go/log-injection).

// sanitizeLog strips CR and LF from s.
func sanitizeLog(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "\r", ""), "\n", "")
}

// bounded sanitizes s and cuts it to at most max bytes.
func bounded(s string, max int) string {
	s = sanitizeLog(s)
	if len(s) > max {
		return s[:max]
	}
	return s
}
