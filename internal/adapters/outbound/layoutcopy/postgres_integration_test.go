//go:build integration

package layoutcopy_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/layoutcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/repotest"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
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

func aisleEvent(id string) usecases.FacilityLayoutRequest {
	return usecases.FacilityLayoutRequest{EventId: id, Change: usecases.AisleAccessDeclared, Aisle: ports.AisleAccessRecord{
		AisleId: "WH1-STOR-AMB-A07", SiteCode: "WH1", AccessClass: "LIFT_LOW", LevelAccess: map[string]string{"06": "LIFT_HIGH"},
		DeclaredAt: time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC),
	}}
}

// The write joins the UnitOfWork transaction: the processed-event claim and
// the copy write commit together, so a duplicate delivery has one effect.
func TestPostgresStore_ClaimAndWriteAreAtomic(t *testing.T) {
	pool := copyDB(t)
	s := layoutcopy.NewPostgresStore(pool)
	uc := &usecases.ApplyFacilityLayoutEvent{Processed: postgres.NewProcessedEventsRepo(pool), Copy: s, UnitOfWork: postgres.NewUnitOfWork(pool)}
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := uc.Execute(ctx, aisleEvent("ce-layout-1")); err != nil {
			t.Fatalf("delivery %d: %v", i, err)
		}
	}
	var claims int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM processed_events WHERE event_id = 'ce-layout-1'`).Scan(&claims); err != nil || claims != 1 {
		t.Fatalf("claims = %d, %v; want 1 (three deliveries, one effect)", claims, err)
	}
	if p, ok, _ := s.AccessProfileOf(ctx, "WH1-STOR-AMB-A07"); !ok || p.AccessClass != "LIFT_LOW" || p.LevelAccess["06"] != "LIFT_HIGH" {
		t.Fatalf("profile = %+v, %v", p, ok)
	}
}

// writeThenFail writes through the real store and then fails, as a database
// that errors after the statement would.
type writeThenFail struct{ *layoutcopy.PostgresStore }

func (w writeThenFail) ReplaceAisleAccess(ctx context.Context, rec ports.AisleAccessRecord) (bool, error) {
	if _, err := w.PostgresStore.ReplaceAisleAccess(ctx, rec); err != nil {
		return false, err
	}
	return false, errors.New("boom after the write")
}

// A failure after the write rolls the write back WITH the processed-event
// claim, so the redelivery re-applies the whole event instead of skipping it.
func TestPostgresStore_AFailedApplyRollsTheClaimAndTheWriteBack(t *testing.T) {
	pool := copyDB(t)
	s := layoutcopy.NewPostgresStore(pool)
	ctx := context.Background()
	processed := postgres.NewProcessedEventsRepo(pool)
	failing := &usecases.ApplyFacilityLayoutEvent{Processed: processed, Copy: writeThenFail{s}, UnitOfWork: postgres.NewUnitOfWork(pool)}
	if err := failing.Execute(ctx, aisleEvent("ce-layout-2")); err == nil {
		t.Fatal("the failure must surface")
	}
	if _, ok, _ := s.AccessProfileOf(ctx, "WH1-STOR-AMB-A07"); ok {
		t.Fatal("the write survived the rollback")
	}
	var claims int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM processed_events WHERE event_id = 'ce-layout-2'`).Scan(&claims); err != nil || claims != 0 {
		t.Fatalf("claims = %d, %v; the claim must roll back with the write", claims, err)
	}
	healthy := &usecases.ApplyFacilityLayoutEvent{Processed: processed, Copy: s, UnitOfWork: postgres.NewUnitOfWork(pool)}
	if err := healthy.Execute(ctx, aisleEvent("ce-layout-2")); err != nil {
		t.Fatalf("redelivery: %v", err)
	}
	if _, ok, _ := s.AccessProfileOf(ctx, "WH1-STOR-AMB-A07"); !ok {
		t.Fatal("the redelivery did not re-apply the event")
	}
}

func tablesPresent(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM information_schema.tables WHERE table_name IN ('aisle_access_copy', 'slot_handling_unit_copy')`).Scan(&n); err != nil {
		t.Fatalf("count tables: %v", err)
	}
	return n
}

// TestMigration0030_UpAndDown steps to the migration before the layout copy,
// proves the tables are absent, applies the migration, proves the table
// constraints (a profile row must carry a class or levels, and the levels
// must be an object), steps back down, and up again.
func TestMigration0030_UpAndDown(t *testing.T) {
	pool := copyDB(t)
	ctx := context.Background()
	m, err := migrate.New("file://../../../../migrations", pool.Config().ConnString())
	if err != nil {
		t.Fatalf("migrate.New: %v", err)
	}
	t.Cleanup(func() { _, _ = m.Close() })

	if got := tablesPresent(t, pool); got != 2 {
		t.Fatalf("at the head there are %d layout tables, want 2", got)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO aisle_access_copy (aisle_id, site_code, updated_at) VALUES ('A', 'WH1', now())`); err == nil {
		t.Fatal("a profile row with neither a class nor levels must be refused")
	}
	if _, err := pool.Exec(ctx, `INSERT INTO aisle_access_copy (aisle_id, site_code, level_access, updated_at) VALUES ('A', 'WH1', '["06"]', now())`); err == nil {
		t.Fatal("levels that are not an object must be refused")
	}
	if err := m.Migrate(29); err != nil {
		t.Fatalf("migrate down to 0029: %v", err)
	}
	if got := tablesPresent(t, pool); got != 0 {
		t.Fatalf("after the down step there are %d layout tables, want 0", got)
	}
	if err := m.Up(); err != nil {
		t.Fatalf("migrate up again: %v", err)
	}
	if got := tablesPresent(t, pool); got != 2 {
		t.Fatalf("after re-applying there are %d layout tables, want 2", got)
	}
}
