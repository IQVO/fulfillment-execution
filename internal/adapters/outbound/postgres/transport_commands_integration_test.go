//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/repotest"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

func seedTask(t *testing.T, repo *postgres.TaskRepo, id string) {
	t.Helper()
	ctx := context.Background()
	if got, err := repo.FindById(ctx, shared.TaskId(id)); err != nil || got != nil {
		return
	}
	tk := task.New(shared.TaskId(id), task.Pick, shared.NewCPT(time.Now().Add(time.Hour)), shared.OrderRef("ORD-"+id), shared.NewCapabilitySet("pick"), false, false)
	if err := repo.Save(ctx, tk); err != nil {
		t.Fatalf("seed task %s: %v", id, err)
	}
}

// The Postgres outbox passes the same suite as the in-memory double.
func TestTransportCommands_Contract(t *testing.T) {
	repotest.RunTransportCommands(t, func(t *testing.T) repotest.CommandsHarness {
		pool := outboxDB(t)
		tasks := postgres.NewTaskRepo(pool)
		return repotest.CommandsHarness{
			Store: postgres.NewTransportCommands(pool),
			Seed:  func(t *testing.T, id string) { seedTask(t, tasks, id) },
		}
	})
}

// The request-id uniqueness is enforced by the database, not only by the use
// case, and the violation surfaces as the domain error — never a raw pq one.
func TestTransportCommands_UniqueIndexIsTheBackstop(t *testing.T) {
	pool := outboxDB(t)
	seedTask(t, postgres.NewTaskRepo(pool), "t1")
	store := postgres.NewTransportCommands(pool)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Microsecond)
	first := ports.TransportCommand{ID: "c1", TaskID: "t1", Kind: ports.TransportCommandRequest,
		Payload: ports.TransportRequest{RequestID: "t1-attempt-1"}, IdempotencyKey: "k1", NextAttemptAt: now, CreatedAt: now}
	if err := store.Enqueue(ctx, first); err != nil {
		t.Fatal(err)
	}
	dup := first
	dup.ID = "c2"
	err := store.Enqueue(ctx, dup)
	if !errors.Is(err, ports.ErrTransportRequestExists) {
		t.Fatalf("Enqueue = %v, want ports.ErrTransportRequestExists", err)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		t.Fatalf("a raw pg error leaks through the port: %v", pgErr)
	}
	// The database itself refuses it too (the index, not just the repo's mapping).
	_, rawErr := pool.Exec(ctx, `INSERT INTO transport_commands (id, task_id, kind, payload, idempotency_key, next_attempt_at, created_at)
		VALUES ('raw', 't1', 'REQUEST', '{"transport_request_id":"t1-attempt-1"}', 'k', now(), now())`)
	if !errors.As(rawErr, &pgErr) || pgErr.Code != "23505" || pgErr.ConstraintName != "idx_transport_commands_request" {
		t.Fatalf("raw insert error = %v, want 23505 on idx_transport_commands_request", rawErr)
	}
	// created_at has no default: omitting it is a database error.
	_, noDefault := pool.Exec(ctx, `INSERT INTO transport_commands (id, task_id, kind, payload, idempotency_key, next_attempt_at)
		VALUES ('nodef', 't1', 'REQUEST', '{"transport_request_id":"x"}', 'k', now())`)
	if !errors.As(noDefault, &pgErr) || pgErr.Code != "23502" {
		t.Fatalf("insert without created_at = %v, want not-null violation 23502 (no default)", noDefault)
	}
}

// The command row's task must exist (foreign key) and Enqueue joins the unit
// of work: a rolled-back unit leaves no row.
func TestTransportCommands_EnqueueBindsToTheUnitOfWork(t *testing.T) {
	pool := outboxDB(t)
	seedTask(t, postgres.NewTaskRepo(pool), "t1")
	store := postgres.NewTransportCommands(pool)
	uow := postgres.NewUnitOfWork(pool)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Microsecond)
	boom := errors.New("boom")
	err := uow.Execute(ctx, func(ctx context.Context) error {
		c := ports.TransportCommand{ID: "c1", TaskID: "t1", Kind: ports.TransportCommandRequest,
			Payload: ports.TransportRequest{RequestID: "t1-attempt-1"}, IdempotencyKey: "k", NextAttemptAt: now, CreatedAt: now}
		if err := store.Enqueue(ctx, c); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("Execute = %v", err)
	}
	if got, _ := store.FindByID(ctx, "c1"); got != nil {
		t.Fatalf("the row of a rolled-back unit of work survived: %+v", got)
	}
}

// A task id the outbox row references must exist.
func TestTransportCommands_UnknownTaskIsRefused(t *testing.T) {
	pool := outboxDB(t)
	now := time.Now().UTC()
	err := postgres.NewTransportCommands(pool).Enqueue(context.Background(), ports.TransportCommand{
		ID: "c1", TaskID: "ghost", Kind: ports.TransportCommandRequest,
		Payload: ports.TransportRequest{RequestID: "ghost-attempt-1"}, IdempotencyKey: "k", NextAttemptAt: now, CreatedAt: now})
	if err == nil || errors.Is(err, ports.ErrTransportRequestExists) {
		t.Fatalf("Enqueue for an unknown task = %v, want a foreign-key error", err)
	}
}
