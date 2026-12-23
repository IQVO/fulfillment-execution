//go:build integration

package layoutcopy_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/layoutcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/repotest"
)

// copyDB boots a throwaway Postgres (testcontainers, never an external
// DATABASE_URL), runs every migration and returns a pool.
func copyDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	container, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("fulfillment_execution"),
		tcpostgres.WithUsername("fulfillment"),
		tcpostgres.WithPassword("fulfillment"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		t.Fatalf("start postgres container: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(container) })
	url, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}
	if err := postgres.Migrate(url, "../../../../migrations"); err != nil {
		t.Fatalf("run migrations: %v", err)
	}
	pool, err := postgres.NewPool(ctx, url)
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// The Postgres layout copy passes the same contract suite as the in-memory
// double. One container serves every case; fresh empties both tables.
func TestPostgresStore_LayoutCopyContract(t *testing.T) {
	pool := copyDB(t)
	repotest.RunLayoutCopy(t, func(t *testing.T) repotest.LayoutStore {
		if _, err := pool.Exec(context.Background(), `TRUNCATE aisle_access_copy, slot_handling_unit_copy`); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		return layoutcopy.NewPostgresStore(pool)
	})
}
