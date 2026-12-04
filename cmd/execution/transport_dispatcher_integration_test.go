//go:build integration

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/system"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// mfcStandIn is a material-flow-control double that records every request
// and, while it answers, counts the Postgres sessions left "idle in
// transaction": the proof that no unit of work is open around the REST call.
type mfcStandIn struct {
	mu       sync.Mutex
	ids      []string
	keys     []string
	idleInTx []int
	pool     *pgxpool.Pool
	answer   func(id string, w http.ResponseWriter)
}

func (m *mfcStandIn) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ID string `json:"transport_request_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	var idle int
	_ = m.pool.QueryRow(r.Context(), `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state LIKE 'idle in transaction%'`).Scan(&idle)
	m.mu.Lock()
	m.ids = append(m.ids, body.ID)
	m.keys = append(m.keys, r.Header.Get("Idempotency-Key"))
	m.idleInTx = append(m.idleInTx, idle)
	m.mu.Unlock()
	m.answer(body.ID, w)
}

func (m *mfcStandIn) seen() ([]string, []string, []int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.ids...), append([]string(nil), m.keys...), append([]int(nil), m.idleInTx...)
}

type transportPG struct {
	storage storageAdapters
	wiring  transportWiring
	mfc     *mfcStandIn
	create  *usecases.CreateTask
}

func startTransportPG(t *testing.T, answer func(id string, w http.ResponseWriter)) *transportPG {
	t.Helper()
	ctx := context.Background()
	pg, err := tcpostgres.Run(ctx, "postgres:16-alpine", tcpostgres.WithDatabase("fe"), tcpostgres.WithUsername("fe"),
		tcpostgres.WithPassword("fe"), tcpostgres.BasicWaitStrategies())
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(pg) })
	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	storage, err := openStorage(ctx, quietLogger(), dsn, dsn, "../../migrations")
	if err != nil {
		t.Fatalf("openStorage: %v", err)
	}
	t.Cleanup(storage.pool.Close)

	mfc := &mfcStandIn{pool: storage.pool, answer: answer}
	srv := httptest.NewServer(mfc)
	t.Cleanup(srv.Close)

	cfg := transportBootConfig{baseURL: srv.URL, consumerGroup: "g",
		config: usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()}}
	publisher, _, closePub, err := buildEventPublisher(storage, []string{"127.0.0.1:1"}, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closePub)
	w, err := buildTransport(transportDeps{cfg: cfg, storage: storage, publisher: publisher, clock: system.Clock{}, brokers: []string{"127.0.0.1:1"}, logger: quietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)

	loopCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go runTransportDispatcher(loopCtx, done, w.dispatcher, w.kick.wake(), transportPollInterval, quietLogger())
	t.Cleanup(func() { stop(); <-done })
	return &transportPG{storage: storage, wiring: w, mfc: mfc, create: newCreateTask(storage, publisher, system.Clock{}, w.request)}
}

// releaseReplenish creates the AS/RS REPLENISH task through the real use
// case (the REQUEST row is enqueued in its unit of work and the after-commit
// kick wakes the loop).
func (p *transportPG) releaseReplenish(t *testing.T) *task.Task {
	t.Helper()
	move, err := task.NewReplenishmentMove("req-1", "SKU-1", "WH1-AUTO-ASRS-ASRS1-02-14-S3", "WH1-FWD-AMB-A01-01-01-A", 24, "NORMAL")
	if err != nil {
		t.Fatal(err)
	}
	tk, err := p.create.ExecuteReplenishmentFor(context.Background(), shared.NewCPT(time.Now().Add(time.Hour)), "replenish-req-1",
		shared.NewCapabilitySet(), move, usecases.TransportInput{ContainerID: "TOTE-1", Destination: "FWD1"})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	return tk
}

func (p *transportPG) waitTask(t *testing.T, id shared.TaskId, what string, cond func(*task.Task) bool) *task.Task {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		tk, err := p.storage.taskRepo.FindById(context.Background(), id)
		if err == nil && tk != nil && cond(tk) {
			return tk
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
	return nil
}

// The dispatcher drains a REQUEST row written by the use case, calls MFC
// OUTSIDE any transaction (no session idle in transaction during the call),
// and applies the acceptance in a second unit of work that Postgres kept.
func TestTransportDispatcher_PostgresAcceptsOutsideAnyTransaction(t *testing.T) {
	p := startTransportPG(t, func(id string, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"transport_order_id":"to-` + id + `"}`))
	})
	tk := p.releaseReplenish(t)
	if tk.Status() != task.AwaitingContainer {
		t.Fatalf("the task must wait for its container, got %s", tk.Status())
	}
	got := p.waitTask(t, tk.Id(), "the acceptance to be persisted", func(x *task.Task) bool {
		return x.Transport().State == task.TransportAccepted
	})
	if got.Transport().OrderID != "to-"+string(tk.Id())+"-attempt-1" {
		t.Fatalf("order id = %q", got.Transport().OrderID)
	}
	ids, keys, idle := p.mfc.seen()
	if len(ids) != 1 || ids[0] != string(tk.Id())+"-attempt-1" || keys[0] != ids[0] {
		t.Fatalf("one request with its own id as key expected, got ids=%v keys=%v", ids, keys)
	}
	if idle[0] != 0 {
		t.Fatalf("%d sessions were idle in transaction while MFC was being called: a unit of work was open around the REST call", idle[0])
	}
	row, err := p.wiring.dispatcher.Commands.FindByID(context.Background(), ids[0])
	if err != nil || row == nil {
		t.Fatalf("row: %v %v", row, err)
	}
	due, _ := p.wiring.dispatcher.Commands.Due(context.Background(), time.Now().Add(time.Hour), 10)
	if len(due) != 0 {
		t.Fatalf("the answered row must be DONE, still due: %+v", due)
	}
}

// A 422 OUTCOME refusal ends the attempt and enqueues attempt 2 (a NEW id and
// key, P4-R21) due after the backoff, all persisted in Postgres.
func TestTransportDispatcher_PostgresOutcomeRefusalMintsANewAttempt(t *testing.T) {
	p := startTransportPG(t, func(_ string, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"type":"https://x/problems/container-busy","code":"container-busy","reason":"CONTAINER_BUSY","status":422}`))
	})
	tk := p.releaseReplenish(t)
	got := p.waitTask(t, tk.Id(), "attempt 2 to be minted", func(x *task.Task) bool { return x.Transport().Attempt == 2 })
	if got.Transport().State != task.TransportRequested {
		t.Fatalf("attempt 2 must be Requested, got %+v", got.Transport())
	}
	next, err := p.wiring.dispatcher.Commands.FindByID(context.Background(), string(tk.Id())+"-attempt-2")
	if err != nil || next == nil || next.IdempotencyKey != string(tk.Id())+"-attempt-2" {
		t.Fatalf("attempt 2 row with its own key expected, got %+v err=%v", next, err)
	}
	if !next.NextAttemptAt.After(time.Now().Add(20 * time.Second)) {
		t.Fatalf("attempt 2 must wait out the 30 s backoff, due %v", next.NextAttemptAt)
	}
	if ids, _, _ := p.mfc.seen(); len(ids) != 1 {
		t.Fatalf("the rejected id must never be retried, MFC saw %v", ids)
	}
}
