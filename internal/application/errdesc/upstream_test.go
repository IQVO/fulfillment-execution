package errdesc_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"
)

func TestUpstreamTextReachesTheCallerButNotTelemetry(t *testing.T) {
	sentinel := errors.New("sibling unavailable")
	err := fmt.Errorf("%w: status %d: %w", sentinel, 503, errdesc.Upstream("secret-body"))
	if got := err.Error(); got != "sibling unavailable: status 503: secret-body" {
		t.Fatalf("Error() = %q", got)
	}
	if got := errdesc.Safe(err); got != "sibling unavailable: status 503: upstream response text redacted" {
		t.Fatalf("Safe() = %q", got)
	}
	if !errors.Is(err, sentinel) {
		t.Fatal("sentinel lost")
	}
	if got := errdesc.Safe(fmt.Errorf("empty: %w", errdesc.Upstream(""))); got != "empty: " {
		t.Fatalf("Safe(empty) = %q", got)
	}
}
