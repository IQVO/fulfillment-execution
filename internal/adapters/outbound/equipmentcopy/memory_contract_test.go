package equipmentcopy_test

import (
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/repotest"
)

// The in-memory equipment copy passes the same contract suite as Postgres.
func TestMemoryStore_EquipmentCopyContract(t *testing.T) {
	repotest.RunEquipmentCopy(t, func(*testing.T) repotest.EquipmentStore { return equipmentcopy.NewMemoryStore() })
}

// ...and the GrantsAtSite suite the equipment wait sweep reads (ADR 0077).
func TestMemoryStore_SiteGrantsContract(t *testing.T) {
	repotest.RunEquipmentSiteGrants(t, func(*testing.T) repotest.EquipmentStore { return equipmentcopy.NewMemoryStore() })
}
