//go:build integration

package equipmentcopy_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/repotest"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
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

// The Postgres equipment copy passes the same contract suite as the in-memory
// double. One container serves every case; fresh empties both tables.
func TestPostgresStore_EquipmentCopyContract(t *testing.T) {
	pool := copyDB(t)
	repotest.RunEquipmentCopy(t, func(t *testing.T) repotest.EquipmentStore {
		if _, err := pool.Exec(context.Background(), `TRUNCATE equipment_unit_copy, equipment_session_copy`); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		return equipmentcopy.NewPostgresStore(pool)
	})
}

// ...and the GrantsAtSite suite the equipment wait sweep reads (ADR 0079).
func TestPostgresStore_SiteGrantsContract(t *testing.T) {
	pool := copyDB(t)
	repotest.RunEquipmentSiteGrants(t, func(t *testing.T) repotest.EquipmentStore {
		if _, err := pool.Exec(context.Background(), `TRUNCATE equipment_unit_copy, equipment_session_copy`); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		return equipmentcopy.NewPostgresStore(pool)
	})
}

var signOnAt = time.Date(2026, 12, 23, 10, 0, 7, 0, time.UTC)

func signOnRequest(id string) usecases.EquipmentRequest {
	return usecases.EquipmentRequest{
		EventId: id,
		Change:  usecases.EquipmentSessionStarted,
		Unit:    ports.EquipmentUnitStatus{UnitId: "unit-1", Site: "WH1", Status: "IN_USE", Version: 3, At: signOnAt},
		Start: ports.EquipmentSessionStart{
			SessionId: "sess-1", UnitId: "unit-1", StationId: "S-12", AssociateId: "A-100",
			Capabilities: shared.NewCapabilitySet("access:LIFT_HIGH", "hu:pallet"), StartedAt: signOnAt,
		},
	}
}

func holds(t *testing.T, s *equipmentcopy.PostgresStore) int {
	t.Helper()
	got, err := s.GrantsFor(context.Background(), "S-12", station.OccupantId("A-100"), signOnAt.Add(time.Minute))
	if err != nil {
		t.Fatalf("grants: %v", err)
	}
	return len(got)
}

// The writes join the UnitOfWork transaction: the processed-event claim, the
// session and the unit status commit together, so a duplicate delivery has
// one effect.
func TestPostgresStore_ClaimAndWriteAreAtomic(t *testing.T) {
	pool := copyDB(t)
	s := equipmentcopy.NewPostgresStore(pool)
	uc := &usecases.ApplyEquipmentEvent{Processed: postgres.NewProcessedEventsRepo(pool), Copy: s, UnitOfWork: postgres.NewUnitOfWork(pool)}
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := uc.Execute(ctx, signOnRequest("ce-equip-1")); err != nil {
			t.Fatalf("delivery %d: %v", i, err)
		}
	}
	var claims, sessions int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM processed_events WHERE event_id = 'ce-equip-1'`).Scan(&claims); err != nil || claims != 1 {
		t.Fatalf("claims = %d, %v; want 1 (three deliveries, one effect)", claims, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM equipment_session_copy`).Scan(&sessions); err != nil || sessions != 1 {
		t.Fatalf("sessions = %d, %v; want 1", sessions, err)
	}
	if st, v, ok, _ := s.UnitStatusOf(ctx, "unit-1"); !ok || st != "IN_USE" || v != 3 {
		t.Fatalf("unit = %q v%d ok=%v; the sign-on carries the unit status", st, v, ok)
	}
	if n := holds(t, s); n != 2 {
		t.Fatalf("the occupant holds %d capabilities, want 2", n)
	}
}

// failAfterStatus writes the status through the real store and then fails, as
// a database that errors after the statement would.
type failAfterStatus struct{ *equipmentcopy.PostgresStore }

func (w failAfterStatus) RecordUnitStatus(ctx context.Context, rec ports.EquipmentUnitStatus) (bool, error) {
	if _, err := w.PostgresStore.RecordUnitStatus(ctx, rec); err != nil {
		return false, err
	}
	return false, errBoom
}

var errBoom = errors.New("boom after the write")

// A failure after the writes rolls the session, the status and the
// processed-event claim back together, so the redelivery re-applies the whole
// event instead of skipping it.
func TestPostgresStore_AFailedApplyRollsTheClaimAndTheWritesBack(t *testing.T) {
	pool := copyDB(t)
	s := equipmentcopy.NewPostgresStore(pool)
	ctx := context.Background()
	processed := postgres.NewProcessedEventsRepo(pool)
	failing := &usecases.ApplyEquipmentEvent{Processed: processed, Copy: failAfterStatus{s}, UnitOfWork: postgres.NewUnitOfWork(pool)}
	if err := failing.Execute(ctx, signOnRequest("ce-equip-2")); err == nil {
		t.Fatal("the failure must surface")
	}
	if n := holds(t, s); n != 0 {
		t.Fatalf("the session survived the rollback (%d grants)", n)
	}
	if _, _, ok, _ := s.UnitStatusOf(ctx, "unit-1"); ok {
		t.Fatal("the status survived the rollback")
	}
	var claims int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM processed_events WHERE event_id = 'ce-equip-2'`).Scan(&claims); err != nil || claims != 0 {
		t.Fatalf("claims = %d, %v; the claim must roll back with the writes", claims, err)
	}
	healthy := &usecases.ApplyEquipmentEvent{Processed: processed, Copy: s, UnitOfWork: postgres.NewUnitOfWork(pool)}
	if err := healthy.Execute(ctx, signOnRequest("ce-equip-2")); err != nil {
		t.Fatalf("redelivery: %v", err)
	}
	if n := holds(t, s); n != 2 {
		t.Fatalf("the redelivery did not re-apply the event (%d grants)", n)
	}
}

func equipmentTables(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM information_schema.tables WHERE table_name IN ('equipment_unit_copy', 'equipment_session_copy')`).Scan(&n); err != nil {
		t.Fatalf("count tables: %v", err)
	}
	return n
}

// TestMigration0031_UpAndDown steps to the migration before the equipment
// copy, proves the tables are absent, applies the migration, proves the
// partial index and the version constraint, steps back down, and up again.
func TestMigration0031_UpAndDown(t *testing.T) {
	pool := copyDB(t)
	ctx := context.Background()
	m, err := migrate.New("file://../../../../migrations", pool.Config().ConnString())
	if err != nil {
		t.Fatalf("migrate.New: %v", err)
	}
	t.Cleanup(func() { _, _ = m.Close() })

	if got := equipmentTables(t, pool); got != 2 {
		t.Fatalf("at the head there are %d equipment tables, want 2", got)
	}
	var def string
	if err := pool.QueryRow(ctx, `SELECT indexdef FROM pg_indexes WHERE tablename = 'equipment_session_copy' AND indexname = 'equipment_session_copy_open_station_idx'`).Scan(&def); err != nil {
		t.Fatalf("the open-session index is missing: %v", err)
	}
	if want := "WHERE (ended_at IS NULL)"; !strings.Contains(def, want) {
		t.Fatalf("index definition %q must be partial (%s)", def, want)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO equipment_unit_copy (unit_id, site, status, version, updated_at) VALUES ('u', 'WH1', 'AVAILABLE', 0, now())`); err == nil {
		t.Fatal("a unit version below 1 must be refused")
	}
	if err := m.Migrate(30); err != nil {
		t.Fatalf("migrate down to 0030: %v", err)
	}
	if got := equipmentTables(t, pool); got != 0 {
		t.Fatalf("after the down step there are %d equipment tables, want 0", got)
	}
	if err := m.Up(); err != nil {
		t.Fatalf("migrate up again: %v", err)
	}
	if got := equipmentTables(t, pool); got != 2 {
		t.Fatalf("after re-applying there are %d equipment tables, want 2", got)
	}
}
