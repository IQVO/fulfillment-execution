//go:build integration

package kafka_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"

	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
)

func TestDeadLetterWriter_FirstWriteToAbsentTopicAutoCreatesAndLands(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	c, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1", tckafka.WithClusterID("fe-dlq-autocreate"))
	if err != nil {
		t.Fatalf("kafka: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(c) })
	brokers, err := c.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	topic := fmt.Sprintf("warehouse.itest.%d.dlq", time.Now().UnixNano())
	raw := outboundkafka.NewDeadLetterWriter(brokers)
	t.Cleanup(func() { _ = raw.Close() })
	w := outboundkafka.NewDeadLetterSink(raw)
	if err := w.WriteMessages(ctx, kafkago.Message{Topic: topic, Key: []byte("k"), Value: []byte("poison")}); err != nil {
		t.Fatalf("first write to an absent topic failed: %v", err)
	}
	r := kafkago.NewReader(kafkago.ReaderConfig{Brokers: brokers, Topic: topic, Partition: 0, MaxWait: time.Second})
	t.Cleanup(func() { _ = r.Close() })
	m, err := r.ReadMessage(ctx)
	if err != nil || string(m.Value) != "poison" {
		t.Fatalf("read back: %v %q", err, m.Value)
	}
}
