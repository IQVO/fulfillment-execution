//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"

	"github.com/golang-migrate/migrate/v4"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/repotest"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

// The Postgres TaskRepo passes the same equipment wait suite as the in-memory
// double (ADR 0077).
func TestTaskRepo_EquipmentWaitContract(t *testing.T) {
	repotest.RunTaskEquipmentWait(t, func(t *testing.T) ports.TaskRepo {
		return postgres.NewTaskRepo(outboxDB(t))
	})
}

func waitColumnCount(t *testing.T, q func(ctx context.Context, sql string, args ...any) (int, error)) int {
	t.Helper()
	n, err := q(context.Background(), `SELECT count(*) FROM information_schema.columns WHERE table_name = 'tasks' AND column_name IN ('equipment_wait_since', 'equipment_wait_reported_at')`)
	if err != nil {
		t.Fatalf("count columns: %v", err)
	}
	return n
}

// Migration 0033 adds the two nullable columns, no default, and steps back
// down and up again.
func TestMigration0033_UpAndDown(t *testing.T) {
	pool := outboxDB(t)
	ctx := context.Background()
	count := func(ctx context.Context, sql string, args ...any) (int, error) {
		var n int
		err := pool.QueryRow(ctx, sql, args...).Scan(&n)
		return n, err
	}
	if got := waitColumnCount(t, count); got != 2 {
		t.Fatalf("at the head there are %d equipment wait columns, want 2", got)
	}
	var nullable, def *string
	if err := pool.QueryRow(ctx, `SELECT is_nullable, column_default FROM information_schema.columns WHERE table_name = 'tasks' AND column_name = 'equipment_wait_reported_at'`).Scan(&nullable, &def); err != nil {
		t.Fatal(err)
	}
	if nullable == nil || *nullable != "YES" || def != nil {
		t.Fatalf("equipment_wait_reported_at must be nullable with no default, got nullable=%v default=%v", nullable, def)
	}
	m, err := migrate.New("file://../../../../migrations", pool.Config().ConnString())
	if err != nil {
		t.Fatalf("migrate.New: %v", err)
	}
	t.Cleanup(func() { _, _ = m.Close() })
	if err := m.Migrate(32); err != nil {
		t.Fatalf("migrate down to 0032: %v", err)
	}
	if got := waitColumnCount(t, count); got != 0 {
		t.Fatalf("after the down step there are %d equipment wait columns, want 0", got)
	}
	if err := m.Up(); err != nil && !strings.Contains(err.Error(), "no change") {
		t.Fatalf("migrate up again: %v", err)
	}
	if got := waitColumnCount(t, count); got != 2 {
		t.Fatalf("after re-applying there are %d equipment wait columns, want 2", got)
	}
}
