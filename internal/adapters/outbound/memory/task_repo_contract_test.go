package memory_test

import (
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/repotest"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

// The in-memory TaskRepo passes the same transport suite as Postgres.
func TestTaskRepo_TransportContract(t *testing.T) {
	repotest.RunTaskTransport(t, func(*testing.T) ports.TaskRepo { return memory.NewTaskRepo() })
}

// ...and the FindClaimedByStation suite the lease release reads (ADR 0076).
func TestTaskRepo_ClaimedByStationContract(t *testing.T) {
	repotest.RunTaskClaimedByStation(t, func(*testing.T) ports.TaskRepo { return memory.NewTaskRepo() })
}

// ...and the equipment wait suite the stall sweep reads (ADR 0077).
func TestTaskRepo_EquipmentWaitContract(t *testing.T) {
	repotest.RunTaskEquipmentWait(t, func(*testing.T) ports.TaskRepo { return memory.NewTaskRepo() })
}
