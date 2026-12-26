package http

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
)

type leakyPgError struct{}

func (leakyPgError) Error() string    { return "duplicate key: (sku)=(secret-value)" }
func (leakyPgError) SQLState() string { return "23505" }

func captureDefaultLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

func assertRedacted(t *testing.T, got string) {
	t.Helper()
	if strings.Contains(got, "secret-value") || !strings.Contains(got, "23505") {
		t.Errorf("not redacted: %s", got)
	}
}

func TestReadinessLogCarriesNoDatabaseValues(t *testing.T) {
	buf := captureDefaultLog(t)
	gate := NewReadiness(time.Nanosecond, time.Second, Dependency{Name: "db", Check: func(context.Context) error {
		return fmt.Errorf("save: %w", leakyPgError{})
	}})
	gate.Failing(context.Background())
	assertRedacted(t, buf.String())
}
