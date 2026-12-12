package memory_test

import (
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/repotest"
)

// The in-memory double passes the same suite as Postgres.
func TestTransportCommands_Contract(t *testing.T) {
	repotest.RunTransportCommands(t, func(*testing.T) repotest.CommandsHarness {
		return repotest.CommandsHarness{
			Store: memory.NewTransportCommands(),
			Seed:  func(*testing.T, string) {},
		}
	})
}
