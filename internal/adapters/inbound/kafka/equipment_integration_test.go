//go:build integration

package kafka_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"

	inboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

func startEquipmentConsumerOn(t *testing.T, ctx context.Context, brokers []string, topic, group string, apply *usecases.ApplyEquipmentEvent) (*inboundkafka.EquipmentConsumer, context.CancelFunc, chan error) {
	t.Helper()
	consumer, err := inboundkafka.NewEquipmentConsumer(brokers, topic, group, apply, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- consumer.Run(runCtx) }()
	return consumer, cancel, done
}

// TestEquipmentCopy_FromKafkaToTheCopy is the end-to-end proof of ADR 0074 on
// real infrastructure (testcontainers Kafka + Postgres, the real consumer,
// UnitOfWork and Postgres copy):
//
//  1. a new group starts at the EARLIEST offset: everything published before
//     the consumer joined is applied;
//  2. a sign-on grants the occupant, a sign-off ends it, a sign-off that
//     arrives before its sign-on leaves its session ended, an old status
//     never undoes a newer one;
//  3. a message of another type and a poison message are committed past;
//  4. a duplicate CloudEvents id has exactly one effect, including after a
//     consumer restart (the group redelivers).
func TestEquipmentCopy_FromKafkaToTheCopy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()

	kcontainer, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1", tckafka.WithClusterID("fe-equipment-itest"))
	if err != nil {
		t.Fatalf("start kafka container: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(kcontainer) })
	brokers, err := kcontainer.Brokers(ctx)
	if err != nil {
		t.Fatalf("kafka brokers: %v", err)
	}

	pool := transferDB(t)
	store := equipmentcopy.NewPostgresStore(pool)
	apply := &usecases.ApplyEquipmentEvent{Processed: postgres.NewProcessedEventsRepo(pool), Copy: store, UnitOfWork: postgres.NewUnitOfWork(pool)}

	topic := fmt.Sprintf("%s.itest-%d", inboundkafka.EquipmentTopic, time.Now().UnixNano())
	createTestTopic(t, ctx, brokers[0], topic)
	group := fmt.Sprintf("fe-equipment-itest-%d", time.Now().UnixNano())
	producer := &kafkago.Writer{Addr: kafkago.TCP(brokers...), Topic: topic, RequiredAcks: kafkago.RequireAll, BatchTimeout: 10 * time.Millisecond}
	t.Cleanup(func() { _ = producer.Close() })

	const unitA, unitB = "0194f3c2-7b1a-7c3e-8a5d-000000000001", "0194f3c2-7b1a-7c3e-8a5d-000000000002"
	at := equipT
	on := signOnCE("ce-on-1", "sess-1", 3, at)
	other := equipEvent("ce-type", "com.warehouse.wms.equipment-management.equipmenttype.EquipmentTypeDefined", "EquipmentTypeDefined", at,
		map[string]any{"type_code": "reach-truck", "version": 1})
	published := []kafkago.Message{
		{Key: []byte(unitA), Value: on},
		{Key: []byte(unitA), Value: on}, // redelivered under the same id
		{Key: []byte(unitA), Value: availabilityCE("ce-av-1", 3, "IN_USE", at)},
		{Key: []byte(unitA), Value: other},
		{Key: []byte("poison"), Value: []byte("not json")},
		// a session whose sign-off is applied BEFORE its sign-on (a re-armed parked event)
		{Key: []byte(unitB), Value: signOffCE("ce-off-b", "sess-b", 9, at.Add(time.Hour), "AVAILABLE")},
		{Key: []byte(unitB), Value: signOnCE("ce-on-b", "sess-b", 8, at)},
		// an old status of unit A after a newer one
		{Key: []byte(unitA), Value: availabilityCE("ce-av-new", 6, "OUT_OF_SERVICE", at.Add(2*time.Hour))},
		{Key: []byte(unitA), Value: availabilityCE("ce-av-old", 3, "IN_USE", at)},
	}
	// published BEFORE the consumer joins: a new group must read from the start.
	if err := producer.WriteMessages(ctx, published...); err != nil {
		t.Fatalf("publish: %v", err)
	}
	consumer, stop, done := startEquipmentConsumerOn(t, ctx, brokers, topic, group, apply)
	waitForCommittedOffset(t, ctx, brokers[0], group, topic, int64(len(published)))

	if st, v, ok, err := store.UnitStatusOf(ctx, unitA); err != nil || !ok || st != "OUT_OF_SERVICE" || v != 6 {
		t.Fatalf("unit A = %q v%d ok=%v err=%v; the newest version wins, the old status changed nothing", st, v, ok, err)
	}
	if st, v, ok, _ := store.UnitStatusOf(ctx, unitB); !ok || st != "AVAILABLE" || v != 9 {
		t.Fatalf("unit B = %q v%d ok=%v; want AVAILABLE v9 (the sign-on of version 8 came after it)", st, v, ok)
	}
	if got, _ := store.GrantsFor(ctx, "S-12", "A-100", at.Add(30*time.Minute)); len(got) != 3 {
		t.Fatalf("holds %v inside session b, whose sign-on arrived after its sign-off but whose window is open at +30m", got)
	}
	if got, _ := store.GrantsFor(ctx, "S-12", "A-100", at.Add(2*time.Hour)); len(got) != 0 {
		t.Fatalf("holds %v after session b ended and with unit A out of service", got)
	}
	var claims, sessions int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM processed_events WHERE event_id = 'ce-on-1'`).Scan(&claims); err != nil || claims != 1 {
		t.Fatalf("claims for ce-on-1 = %d, %v; want exactly 1 (two deliveries, one effect)", claims, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM equipment_session_copy WHERE ended_at IS NOT NULL`).Scan(&sessions); err != nil || sessions != 1 {
		t.Fatalf("ended sessions = %d, %v; the session whose sign-off came first must be ended", sessions, err)
	}

	// Redelivery after a RESTART on the same group: still exactly one effect,
	// and a new sign-on is applied.
	stop()
	<-done
	if err := consumer.Close(); err != nil {
		t.Fatalf("close consumer: %v", err)
	}
	consumer2, stop2, done2 := startEquipmentConsumerOn(t, ctx, brokers, topic, group, apply)
	t.Cleanup(func() {
		stop2()
		<-done2
		_ = consumer2.Close()
	})
	later := []kafkago.Message{
		{Key: []byte(unitA), Value: on},
		{Key: []byte(unitA), Value: availabilityCE("ce-av-back", 7, "AVAILABLE", at.Add(3*time.Hour))},
		{Key: []byte(unitA), Value: signOnCE("ce-on-2", "sess-2", 8, at.Add(4*time.Hour))},
	}
	if err := producer.WriteMessages(ctx, later...); err != nil {
		t.Fatalf("publish after the restart: %v", err)
	}
	waitForCommittedOffset(t, ctx, brokers[0], group, topic, int64(len(published)+len(later)))
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM processed_events WHERE event_id = 'ce-on-1'`).Scan(&claims); err != nil || claims != 1 {
		t.Fatalf("claims for ce-on-1 = %d, %v after the restart redelivery; want exactly 1", claims, err)
	}
	if got, _ := store.GrantsFor(ctx, "S-12", "A-100", at.Add(4*time.Hour+time.Minute)); len(got) != 3 || !got.Contains("access:LIFT_HIGH") {
		t.Fatalf("after tomorrow's sign-on the occupant holds %v, want the 3 capabilities (access:LIFT_HIGH translated)", got)
	}
}
