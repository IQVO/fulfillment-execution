//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/repotest"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// The Postgres TaskRepo passes the same transport suite as the in-memory
// double (plan 05b task 6, carry 6).
func TestTaskRepo_TransportContract(t *testing.T) {
	repotest.RunTaskTransport(t, func(t *testing.T) ports.TaskRepo {
		return postgres.NewTaskRepo(outboxDB(t))
	})
}

// A row written before migration 0029 (explicit old column list, no
// transport values) rehydrates to TransportNone / attempt 0.
func TestTaskRepo_PreTransportRowRehydratesToNone(t *testing.T) {
	pool := outboxDB(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO tasks (id, task_type, status, cpt, order_ref, required_capabilities)
		VALUES ('old-1', 'PICK', 'PENDING', now() + interval '1 hour', 'wu-old', ARRAY['pick'])`); err != nil {
		t.Fatalf("insert old-shape row: %v", err)
	}
	got, err := postgres.NewTaskRepo(pool).FindById(ctx, "old-1")
	if err != nil || got == nil {
		t.Fatalf("FindById = %v, %v", got, err)
	}
	if got.Transport() != (task.Transport{State: task.TransportNone}) {
		t.Fatalf("transport = %+v, want TransportNone/attempt 0/LegBase 0", got.Transport())
	}
	var attempt, legBase int
	if err := pool.QueryRow(ctx, `SELECT transport_attempt, transport_leg_base FROM tasks WHERE id = 'old-1'`).Scan(&attempt, &legBase); err != nil || attempt != 0 || legBase != 0 {
		t.Fatalf("defaults: attempt=%d leg_base=%d err=%v, want 0, 0", attempt, legBase, err)
	}
}

// ParseStatus-level consistency: the text in the column is the domain
// constant, and the constant parses back from it.
func TestTaskRepo_AwaitingContainerStatusTextIsTheConstant(t *testing.T) {
	pool := outboxDB(t)
	ctx := context.Background()
	tk := task.New("aw-1", task.Pick, shared.NewCPT(time.Now().Add(time.Hour)), "wu-aw", shared.NewCapabilitySet("pick"), false, false)
	if err := tk.MarkTransportRequested("LPN-1", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := tk.EnterAwaitingContainer(); err != nil {
		t.Fatal(err)
	}
	if err := postgres.NewTaskRepo(pool).Save(ctx, tk); err != nil {
		t.Fatal(err)
	}
	var text string
	if err := pool.QueryRow(ctx, `SELECT status FROM tasks WHERE id = 'aw-1'`).Scan(&text); err != nil {
		t.Fatal(err)
	}
	parsed, err := task.ParseStatus(text)
	if text != string(task.AwaitingContainer) || err != nil || parsed != task.AwaitingContainer {
		t.Fatalf("stored %q, parsed %q, %v; want the constant %q", text, parsed, err, task.AwaitingContainer)
	}
}

// Lost-update proof (Task 3 carry b): the fact consumer and the dispatcher
// both read-modify-write the same task in separate transactions. The reader
// that comes second must wait for the first commit and see its write.
// Without FOR UPDATE the second read sees Requested, and its save erases
// the order id the first one stamped.
func TestTaskRepo_ConcurrentTransactionsLoseNoUpdate(t *testing.T) {
	pool := outboxDB(t)
	repo := postgres.NewTaskRepo(pool)
	uow := postgres.NewUnitOfWork(pool)
	ctx := context.Background()
	tk := task.New("race-1", task.Pick, shared.NewCPT(time.Now().Add(time.Hour)), "wu-race", shared.NewCapabilitySet("pick"), false, false)
	if err := tk.MarkTransportRequested("LPN-1", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := tk.EnterAwaitingContainer(); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, tk); err != nil {
		t.Fatal(err)
	}

	aRead, release, bRead := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	// Always let the first transaction finish, so a failing run cannot leave
	// it holding a connection the pool's cleanup would wait on forever.
	letGo := func() { releaseOnce.Do(func() { close(release) }) }
	defer letGo()
	errs := make(chan error, 2)
	go func() { // the dispatcher applying MFC's 202
		errs <- uow.Execute(ctx, func(ctx context.Context) error {
			cur, err := repo.FindById(ctx, "race-1")
			if err != nil {
				return err
			}
			close(aRead)
			<-release
			if err := cur.MarkTransportAccepted("TO-1", time.Now()); err != nil {
				return err
			}
			return repo.Save(ctx, cur)
		})
	}()
	<-aRead
	go func() { // the consumer applying ContainerArrivedAtStation
		errs <- uow.Execute(ctx, func(ctx context.Context) error {
			cur, err := repo.FindById(ctx, "race-1")
			close(bRead)
			if err != nil {
				return err
			}
			if err := cur.MarkContainerArrived(time.Now()); err != nil {
				return err
			}
			return repo.Save(ctx, cur)
		})
	}()
	select {
	case <-bRead:
		t.Fatal("the second transaction read the task while the first still held it: no row lock")
	case <-time.After(500 * time.Millisecond):
	}
	letGo()
	for i := 0; i < 2; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("transaction %d: %v", i, err)
		}
	}
	got, err := repo.FindById(ctx, "race-1")
	if err != nil || got == nil {
		t.Fatal(err)
	}
	if tr := got.Transport(); tr.State != task.TransportArrivedAtStation || tr.OrderID != "TO-1" {
		t.Fatalf("transport = %+v, want ArrivedAtStation with order TO-1 (a lost update)", tr)
	}
	if got.Status() != task.Pending {
		t.Fatalf("status = %s, want Pending (released by the arrival)", got.Status())
	}
}

// Migration 0029 applies on top of a populated 0028 database (rows survive
// with the defaults), steps down cleanly and back up (the rollback cycle).
func TestMigration0029_UpDownUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	container, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("fulfillment_execution"), tcpostgres.WithUsername("fulfillment"),
		tcpostgres.WithPassword("fulfillment"), tcpostgres.BasicWaitStrategies())
	if err != nil {
		t.Fatalf("start postgres container: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(container) })
	url, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	m, err := migrate.New("file://../../../../migrations", url)
	if err != nil {
		t.Fatalf("migrate.New: %v", err)
	}
	t.Cleanup(func() { _, _ = m.Close() })
	if err := m.Migrate(28); err != nil {
		t.Fatalf("migrate to 0028: %v", err)
	}
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(ctx) })
	if _, err := conn.Exec(ctx, `INSERT INTO tasks (id, task_type, status, cpt, order_ref, required_capabilities)
		VALUES ('old-1', 'PICK', 'PENDING', now() + interval '1 hour', 'wu-old', ARRAY['pick'])`); err != nil {
		t.Fatalf("insert pre-migration task: %v", err)
	}
	count := func(q string) int {
		var n int
		if err := conn.QueryRow(ctx, q).Scan(&n); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return n
	}
	cols := `SELECT count(*) FROM information_schema.columns WHERE table_name = 'tasks' AND (column_name LIKE 'transport\_%' OR column_name = 'container_id')`
	tables := `SELECT count(*) FROM information_schema.tables WHERE table_name = 'transport_commands'`
	if count(cols) != 0 || count(tables) != 0 {
		t.Fatal("at 0028 neither the transport columns nor the table may exist")
	}
	if err := m.Migrate(29); err != nil {
		t.Fatalf("migrate up to 0029: %v", err)
	}
	if got := count(cols); got != 7 {
		t.Fatalf("after 0029 there are %d transport columns, want 7 (container_id, transport_attempt/request_id/order_id/state/refusal/leg_base)", got)
	}
	if count(tables) != 1 || count(`SELECT count(*) FROM tasks WHERE id = 'old-1' AND transport_attempt = 0 AND transport_leg_base = 0 AND container_id IS NULL`) != 1 {
		t.Fatal("the pre-0029 row must survive with the defaults and the table must exist")
	}
	if err := m.Migrate(28); err != nil {
		t.Fatalf("migrate down to 0028: %v", err)
	}
	if count(cols) != 0 || count(tables) != 0 || count(`SELECT count(*) FROM tasks WHERE id = 'old-1'`) != 1 {
		t.Fatal("down must remove the columns and the table and keep the task rows")
	}
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		t.Fatalf("migrate up again: %v", err)
	}
	if count(cols) != 7 || count(tables) != 1 {
		t.Fatal("re-applying 0029 must restore the schema")
	}
}
