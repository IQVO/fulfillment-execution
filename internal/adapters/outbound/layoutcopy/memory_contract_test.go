package layoutcopy_test

import (
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/layoutcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/repotest"
)

// The in-memory layout copy passes the same contract suite as Postgres.
func TestMemoryStore_LayoutCopyContract(t *testing.T) {
	repotest.RunLayoutCopy(t, func(*testing.T) repotest.LayoutStore { return layoutcopy.NewMemoryStore() })
}
