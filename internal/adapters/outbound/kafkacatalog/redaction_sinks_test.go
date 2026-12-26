package kafkacatalog

import (
	"fmt"
	"strings"
	"testing"
)

type leakyPgError struct{}

func (leakyPgError) Error() string    { return "duplicate key: (sku)=(secret-value)" }
func (leakyPgError) SQLState() string { return "23505" }

func assertRedacted(t *testing.T, got string) {
	t.Helper()
	if strings.Contains(got, "secret-value") || !strings.Contains(got, "23505") {
		t.Errorf("not redacted: %s", got)
	}
}

func TestSanitizeErrCarriesNoDatabaseValues(t *testing.T) {
	assertRedacted(t, sanitizeErr(fmt.Errorf("save: %w", leakyPgError{})))
}
