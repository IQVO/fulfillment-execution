//go:build integration

package kafka_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"

	inboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// flakyTasks fails FindById on demand. ApplyTransportFact calls it AFTER
// the inbox claim, inside the same unit of work: a failure there is "a
// handler that fails AFTER the inbox insert".
type flakyTasks struct {
	ports.TaskRepo
	mu       sync.Mutex
	failing  bool
	findCall int
}

func (f *flakyTasks) FindById(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	f.mu.Lock()
	f.findCall++
	failing := f.failing
	f.mu.Unlock()
	if failing {
		return nil, errors.New("simulated failure after the inbox insert")
	}
	return f.TaskRepo.FindById(ctx, id)
}

func (f *flakyTasks) set(failing bool) { f.mu.Lock(); f.failing = failing; f.mu.Unlock() }
func (f *flakyTasks) calls() int       { f.mu.Lock(); defer f.mu.Unlock(); return f.findCall }

func mfcMessage(t *testing.T, id, typ string, data map[string]any) kafkago.Message {
	t.Helper()
	return kafkago.Message{Key: []byte("k-" + id), Value: cloudEvent(id, "/warehouse/material-flow-control", typ, "to-1",
		time.Now().UTC(), "urn:warehouse:material-flow-control:events:TransportAccepted:v1", data)}
}

// TestMaterialFlowConsumer_AtomicityRedeliveryAndSkipsOnRealKafkaAndPostgres
// proves, on testcontainers Kafka + Postgres with the real consumer, group,
// unit of work and inbox:
//
//  1. a handler failure AFTER the inbox insert rolls the claim back, so the
//     redelivery of the SAME CloudEvents id re-applies (asserted by the
//     second delivery reaching the task lookup again, not by reading tables);
//  2. a delivery of an id that was applied is deduplicated;
//  3. an undeclared type is committed past with no DLQ entry, a fact for an
//     id this service never issued is a logged skip (committed, no DLQ);
//  4. a malformed payload is dead-lettered at once with the repo's x-dlq-*
//     headers and original key/value; the loop keeps going.
func TestMaterialFlowConsumer_AtomicityRedeliveryAndSkipsOnRealKafkaAndPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()

	kcontainer, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1", tckafka.WithClusterID("fe-mfc-itest"))
	if err != nil {
		t.Fatalf("start kafka container: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(kcontainer) })
	brokers, err := kcontainer.Brokers(ctx)
	if err != nil {
		t.Fatalf("kafka brokers: %v", err)
	}
	pool := transferDB(t)

	topic := fmt.Sprintf("%s.itest-%d", inboundkafka.MaterialFlowControlTopic, time.Now().UnixNano())
	dlqTopic := inboundkafka.DeadLetterTopic(topic)
	createTestTopic(t, ctx, brokers[0], topic)
	createTestTopic(t, ctx, brokers[0], dlqTopic)
	group := fmt.Sprintf("fe-mfc-itest-%d", time.Now().UnixNano())

	tasks := &flakyTasks{TaskRepo: memory.NewTaskRepo()}
	apply := &usecases.ApplyTransportFact{
		Tasks: tasks, Processed: postgres.NewProcessedEventsRepo(pool), Publisher: events.NewBufferedPublisher(),
		Clock: memory.NewFixedClock(time.Now()), UnitOfWork: postgres.NewUnitOfWork(pool),
		Config: usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()},
	}
	dlqWriter := &kafkago.Writer{Addr: kafkago.TCP(brokers...)}
	t.Cleanup(func() { _ = dlqWriter.Close() })
	consumer, err := inboundkafka.NewMaterialFlowConsumer(usecases.TransportModeHTTP, brokers, topic, group, apply, dlqWriter,
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil || consumer == nil {
		t.Fatalf("new consumer: %v %v", consumer, err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- consumer.Run(runCtx) }()
	t.Cleanup(func() { stop(); <-done; _ = consumer.Close() })

	producer := &kafkago.Writer{Addr: kafkago.TCP(brokers...), Topic: topic, RequiredAcks: kafkago.RequireAll, BatchTimeout: 10 * time.Millisecond}
	t.Cleanup(func() { _ = producer.Close() })
	publish := func(m kafkago.Message) {
		t.Helper()
		if err := producer.WriteMessages(ctx, m); err != nil {
			t.Fatalf("publish %s: %v", m.Key, err)
		}
	}
	offset := int64(0)
	settled := func() { offset++; waitForCommittedOffset(t, ctx, brokers[0], group, topic, offset) }

	// (1) the handler fails AFTER the inbox insert on every in-process
	// attempt: the claim is rolled back each time, the message is
	// dead-lettered, the offset committed.
	accepted := mfcMessage(t, "ce-atomic-1", inboundkafka.TypeTransportAccepted, map[string]any{
		"transport_order_id": "to-1", "transport_request_id": "ghost-task-attempt-1", "container_id": "TOTE-1",
		"accepted_at": time.Now().UTC().Format(time.RFC3339Nano)})
	tasks.set(true)
	publish(accepted)
	settled()
	if got := tasks.calls(); got != 3 {
		t.Fatalf("task lookups during the failing delivery = %d, want 3 (the bounded in-process attempts)", got)
	}
	assertDeadLettered(t, ctx, brokers, dlqTopic, 0, "k-ce-atomic-1", string(accepted.Value), topic)

	// Redelivery of the SAME id once the fault healed: the claim of the
	// failed deliveries was rolled back, so it re-applies (a lookup).
	tasks.set(false)
	before := tasks.calls()
	publish(accepted)
	settled()
	if tasks.calls() != before+1 {
		t.Fatalf("redelivery reached the use case %d times, want 1: the failed claim was NOT rolled back with the unit of work", tasks.calls()-before)
	}

	// (2) the applied id is now deduplicated.
	before = tasks.calls()
	publish(accepted)
	settled()
	if tasks.calls() != before {
		t.Fatalf("a duplicate of an applied id reached the task lookup (%d extra)", tasks.calls()-before)
	}

	// (3) an undeclared type: committed past, no DLQ.
	publish(mfcMessage(t, "ce-clar", "com.warehouse.wes.material-flow-control.containertrack.ContainerSentToClarification",
		map[string]any{"container_id": "TOTE-1"}))
	settled()
	// (4) malformed payload: dead-lettered at once; the next good one still flows.
	junk := kafkago.Message{Key: []byte("junk"), Value: []byte(`{"flat":"envelope"}`)}
	publish(junk)
	settled()
	assertDeadLettered(t, ctx, brokers, dlqTopic, 1, "junk", string(junk.Value), topic)
	publish(mfcMessage(t, "ce-last", inboundkafka.TypeTransportAccepted, map[string]any{
		"transport_order_id": "to-2", "transport_request_id": "ghost-task-attempt-1", "container_id": "TOTE-2",
		"accepted_at": time.Now().UTC().Format(time.RFC3339Nano)}))
	settled()

	var claims int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM processed_events WHERE event_id IN ('ce-atomic-1','ce-last')`).Scan(&claims); err != nil || claims != 2 {
		t.Fatalf("processed claims = %d (%v), want 2: each applied id claimed exactly once", claims, err)
	}
	assertDLQLength(t, ctx, brokers, dlqTopic, 2)
}

func dlqReader(brokers []string, topic string) *kafkago.Reader {
	return kafkago.NewReader(kafkago.ReaderConfig{Brokers: brokers, Topic: topic, Partition: 0, MinBytes: 1, MaxBytes: 1e6, MaxWait: 200 * time.Millisecond})
}

// assertDeadLettered reads the DLQ entry at offset and checks the repo's
// DLQ parity: key and value preserved, x-dlq-* headers present.
func assertDeadLettered(t *testing.T, ctx context.Context, brokers []string, dlqTopic string, offset int64, key, value, origTopic string) {
	t.Helper()
	r := dlqReader(brokers, dlqTopic)
	defer func() { _ = r.Close() }()
	if err := r.SetOffset(offset); err != nil {
		t.Fatalf("dlq set offset: %v", err)
	}
	rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	m, err := r.ReadMessage(rctx)
	if err != nil {
		t.Fatalf("expected a DLQ entry at offset %d: %v", offset, err)
	}
	if string(m.Key) != key || string(m.Value) != value {
		t.Fatalf("dlq key/value = %q/%q, want the original %q/%q", m.Key, m.Value, key, value)
	}
	hdr := map[string]string{}
	for _, h := range m.Headers {
		hdr[h.Key] = string(h.Value)
	}
	for _, k := range []string{"x-dlq-error", "x-dlq-original-topic", "x-dlq-original-partition", "x-dlq-original-offset", "x-dlq-failed-at"} {
		if hdr[k] == "" {
			t.Fatalf("dlq entry lacks %s: %v", k, hdr)
		}
	}
	if hdr["x-dlq-original-topic"] != origTopic {
		t.Fatalf("x-dlq-original-topic = %q, want %q", hdr["x-dlq-original-topic"], origTopic)
	}
}

// assertDLQLength asserts the DLQ holds exactly n entries (nothing else —
// notably no entry for the undeclared type or a foreign id).
func assertDLQLength(t *testing.T, ctx context.Context, brokers []string, dlqTopic string, n int64) {
	t.Helper()
	conn, err := kafkago.DialLeader(ctx, "tcp", brokers[0], dlqTopic, 0)
	if err != nil {
		t.Fatalf("dial dlq leader: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, last, err := conn.ReadOffsets(); err != nil || last != n {
		t.Fatalf("dlq end offset = %d (%v), want %d", last, err, n)
	}
}
