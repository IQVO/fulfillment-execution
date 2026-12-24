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
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/layoutcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

func startLayoutConsumer(t *testing.T, ctx context.Context, brokers []string, topic, group string, apply *usecases.ApplyFacilityLayoutEvent) (*inboundkafka.FacilityLayoutConsumer, context.CancelFunc, chan error) {
	t.Helper()
	consumer, err := inboundkafka.NewFacilityLayoutConsumer(brokers, topic, group, apply, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- consumer.Run(runCtx) }()
	return consumer, cancel, done
}

// TestFacilityLayoutCopy_FromKafkaToTheCopy is the end-to-end proof of ADR
// 0073 on real infrastructure (testcontainers Kafka + Postgres, the real
// consumer, UnitOfWork and Postgres copy):
//
//  1. a new group starts at the EARLIEST offset: everything published before
//     the consumer joined is applied;
//  2. a profile is replaced by its full state, a clear deletes the row, a
//     decommissioned slot loses its unit;
//  3. a message of another type and a poison message are committed past;
//  4. a duplicate CloudEvents id has exactly one effect, including after a
//     consumer restart (the group redelivers).
func TestFacilityLayoutCopy_FromKafkaToTheCopy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()

	kcontainer, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1", tckafka.WithClusterID("fe-layout-itest"))
	if err != nil {
		t.Fatalf("start kafka container: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(kcontainer) })
	brokers, err := kcontainer.Brokers(ctx)
	if err != nil {
		t.Fatalf("kafka brokers: %v", err)
	}

	pool := transferDB(t)
	store := layoutcopy.NewPostgresStore(pool)
	apply := &usecases.ApplyFacilityLayoutEvent{Processed: postgres.NewProcessedEventsRepo(pool), Copy: store, UnitOfWork: postgres.NewUnitOfWork(pool)}

	topic := fmt.Sprintf("%s.itest-%d", inboundkafka.FacilityLayoutTopic, time.Now().UnixNano())
	createTestTopic(t, ctx, brokers[0], topic)
	group := fmt.Sprintf("fe-layout-itest-%d", time.Now().UnixNano())
	producer := &kafkago.Writer{Addr: kafkago.TCP(brokers...), Topic: topic, RequiredAcks: kafkago.RequireAll, BatchTimeout: 10 * time.Millisecond}
	t.Cleanup(func() { _ = producer.Close() })

	const slotA, slotB = "WH1-STOR-AMB-A07-03-06-B", "WH1-STOR-AMB-A07-03-01-A"
	a07 := aisleDeclaredCE("ce-a07", layoutT, map[string]any{"accessClass": "LIFT_LOW", "levelAccess": map[string]any{"06": "LIFT_HIGH"}})
	other := cloudEvent("ce-other", "/warehouse/facility-layout", "com.warehouse.wms.facility-layout.aisle.AisleRegistered", "WH1-STOR-AMB-A07",
		layoutT, "urn:warehouse:facility-layout:events:AisleRegistered:v1", map[string]any{"aisleId": "WH1-STOR-AMB-A07"})
	published := []kafkago.Message{
		{Key: []byte("WH1-STOR-AMB-A07"), Value: a07},
		{Key: []byte("WH1-STOR-AMB-A07"), Value: a07}, // redelivered under the same id
		{Key: []byte(slotA), Value: slotUnitCE("ce-slot-a", "PALLET", layoutT.Add(time.Minute))},
		{Key: []byte("WH1-STOR-AMB-A07"), Value: other},
		{Key: []byte("poison"), Value: []byte("not json")},
		{Key: []byte("WH1-STOR-AMB-A08"), Value: aisleDeclaredCE("ce-a08", layoutT, map[string]any{"aisleId": "WH1-STOR-AMB-A08", "accessClass": "VNA"})},
		{Key: []byte("WH1-STOR-AMB-A08"), Value: aisleDeclaredCE("ce-a08-clear", layoutT.Add(time.Minute), map[string]any{"aisleId": "WH1-STOR-AMB-A08"})},
		{Key: []byte(slotB), Value: slotUnitAtCE("ce-slot-b", slotB, "CASE", layoutT)},
		{Key: []byte(slotB), Value: layoutEvent("ce-slot-b-gone", inboundkafka.TypeLocationSlotDecommissioned, slotB, "LocationSlotDecommissioned", map[string]any{"locationCode": slotB})},
	}
	// published BEFORE the consumer joins: a new group must read from the start.
	if err := producer.WriteMessages(ctx, published...); err != nil {
		t.Fatalf("publish: %v", err)
	}
	consumer, stop, done := startLayoutConsumer(t, ctx, brokers, topic, group, apply)
	waitForCommittedOffset(t, ctx, brokers[0], group, topic, int64(len(published)))

	if p, ok, err := store.AccessProfileOf(ctx, "WH1-STOR-AMB-A07"); err != nil || !ok || p.AccessClass != "LIFT_LOW" || p.LevelAccess["06"] != "LIFT_HIGH" {
		t.Fatalf("A07 profile = %+v, %v, %v", p, ok, err)
	}
	if _, ok, _ := store.AccessProfileOf(ctx, "WH1-STOR-AMB-A08"); ok {
		t.Fatal("a cleared profile must leave no row")
	}
	if u, ok, _ := store.HandlingUnitOf(ctx, slotA); !ok || u != "PALLET" {
		t.Fatalf("slot A unit = %q, %v", u, ok)
	}
	if _, ok, _ := store.HandlingUnitOf(ctx, slotB); ok {
		t.Fatal("a decommissioned slot must leave no row")
	}
	var claims int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM processed_events WHERE event_id = 'ce-a07'`).Scan(&claims); err != nil || claims != 1 {
		t.Fatalf("claims for ce-a07 = %d, %v; want exactly 1 (two deliveries, one effect)", claims, err)
	}

	// Redelivery after a RESTART on the same group: still exactly one effect.
	stop()
	<-done
	if err := consumer.Close(); err != nil {
		t.Fatalf("close consumer: %v", err)
	}
	consumer2, stop2, done2 := startLayoutConsumer(t, ctx, brokers, topic, group, apply)
	t.Cleanup(func() {
		stop2()
		<-done2
		_ = consumer2.Close()
	})
	if err := producer.WriteMessages(ctx, kafkago.Message{Key: []byte("WH1-STOR-AMB-A07"), Value: a07}); err != nil {
		t.Fatalf("redeliver: %v", err)
	}
	waitForCommittedOffset(t, ctx, brokers[0], group, topic, int64(len(published))+1)
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM processed_events WHERE event_id = 'ce-a07'`).Scan(&claims); err != nil || claims != 1 {
		t.Fatalf("claims for ce-a07 = %d, %v after the restart redelivery; want exactly 1", claims, err)
	}
}
