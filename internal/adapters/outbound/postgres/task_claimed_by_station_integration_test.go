//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/repotest"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

// The Postgres TaskRepo passes the same FindClaimedByStation suite as the
// in-memory double (ADR 0076).
func TestTaskRepo_ClaimedByStationContract(t *testing.T) {
	repotest.RunTaskClaimedByStation(t, func(t *testing.T) ports.TaskRepo {
		return postgres.NewTaskRepo(outboxDB(t))
	})
}

// idx_tasks_lease_station (migration 0032) is partial on the claimed rows and
// the planner can answer the station read, in id order, from it alone (the
// seqscan and bitmap scans are switched off so the choice is the index's).
func TestMigration0032_LeaseStationIndexServesTheStationRead(t *testing.T) {
	pool := outboxDB(t)
	ctx := context.Background()
	var def string
	if err := pool.QueryRow(ctx, `SELECT indexdef FROM pg_indexes WHERE tablename = 'tasks' AND indexname = 'idx_tasks_lease_station'`).Scan(&def); err != nil {
		t.Fatalf("idx_tasks_lease_station is missing: %v", err)
	}
	if want := "WHERE ((status)::text = 'CLAIMED'::text)"; !strings.Contains(def, want) && !strings.Contains(def, "WHERE (status = 'CLAIMED'") {
		t.Fatalf("index definition %q must be partial on the claimed rows", def)
	}
	plan := explain(t, pool, `SELECT id FROM tasks WHERE status = 'CLAIMED' AND lease_station_id = 'S-1' ORDER BY id COLLATE "C"`)
	if !strings.Contains(plan, "idx_tasks_lease_station") {
		t.Fatalf("the station read must use idx_tasks_lease_station, plan:\n%s", plan)
	}
	if strings.Contains(plan, "Sort") {
		t.Fatalf("the index must serve the id order without a sort, plan:\n%s", plan)
	}
}

// The open-session index on the copy is partial on the open rows and serves the
// by-unit read.
func TestMigration0032_OpenSessionByUnitIndexServesTheUnitRead(t *testing.T) {
	pool := outboxDB(t)
	ctx := context.Background()
	var def string
	if err := pool.QueryRow(ctx, `SELECT indexdef FROM pg_indexes WHERE tablename = 'equipment_session_copy' AND indexname = 'equipment_session_copy_open_unit_idx'`).Scan(&def); err != nil {
		t.Fatalf("the open-session-by-unit index is missing: %v", err)
	}
	if want := "WHERE (ended_at IS NULL)"; !strings.Contains(def, want) {
		t.Fatalf("index definition %q must be partial (%s)", def, want)
	}
	plan := explain(t, pool, `SELECT DISTINCT station_id COLLATE "C" FROM equipment_session_copy WHERE unit_id = 'u' AND ended_at IS NULL AND station_id IS NOT NULL`)
	if !strings.Contains(plan, "equipment_session_copy_open_unit_idx") {
		t.Fatalf("the unit read must use the open-by-unit index, plan:\n%s", plan)
	}
}

func explain(t *testing.T, pool *pgxpool.Pool, query string) string {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, set := range []string{"enable_seqscan", "enable_bitmapscan", "enable_sort"} {
		if _, err := tx.Exec(ctx, "SET LOCAL "+set+" = off"); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := tx.Query(ctx, "EXPLAIN "+query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	return collect(t, rows)
}

func collect(t *testing.T, rows pgx.Rows) string {
	t.Helper()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(lines, "\n")
}
