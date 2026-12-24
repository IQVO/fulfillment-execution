package kafka_test

import (
	"context"
	"encoding/json"
	"testing"

	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

func exhaustedEvent() shared.TaskTransportExhausted {
	return shared.NewTaskTransportExhausted("task-rep-1", "req-9", "TOTE-1", 3, "task-rep-1-attempt-3",
		"CONTAINER_BUSY", "attempts exhausted (3 of 3), last failure CONTAINER_BUSY", goldenAt)
}

const exhaustedData = `{"task_id":"task-rep-1","order_ref":"req-9","container_id":"TOTE-1","attempts":3,
	"last_transport_request_id":"task-rep-1-attempt-3","reason":"CONTAINER_BUSY",
	"detail":"attempts exhausted (3 of 3), last failure CONTAINER_BUSY","exhausted_at":"2026-09-30T15:00:00Z"}`

// Plan 05b D8: TaskTransportExhausted goes to the integration topic (which
// exception-management will consume once W0.5c lands; it ignores the type
// today) keyed by the task id, dataschema :v1.
func TestGolden_Integration_TaskTransportExhausted(t *testing.T) {
	p := outboundkafka.NewPublisherWithWriter(nil, nil, nil, goldenID1)
	encs, err := p.Encode(context.Background(), exhaustedEvent())
	if err != nil || len(encs) != 1 {
		t.Fatalf("Encode: %v, %d messages", err, len(encs))
	}
	if encs[0].Topic != outboundkafka.Topic || encs[0].EventType != "com.warehouse.wes.fulfillment-execution.task.TaskTransportExhausted" {
		t.Fatalf("topic/type mismatch: %s %s", encs[0].Topic, encs[0].EventType)
	}
	if string(encs[0].Key) != "task-rep-1" {
		t.Fatalf("key must be the task id, got %q", encs[0].Key)
	}
	e, data := decodeCE[map[string]any](t, encs[0].Value)
	assertJSONEqual(t, mustJSON(t, data), exhaustedData)
	if e.DataSchema() != "urn:warehouse:fulfillment-execution:events:TaskTransportExhausted:v1" || e.Subject() != "task-rep-1" {
		t.Fatalf("dataschema/subject mismatch: %s %s", e.DataSchema(), e.Subject())
	}
	if !e.Time().Equal(goldenAt) {
		t.Fatalf("time must be the stall instant, got %v", e.Time())
	}
}

// ...and, from the SAME domain event, the analytics twin (one outbox id per
// publish: both publishers encode the one event the use case raised).
func TestGolden_Analytics_TaskTransportExhausted(t *testing.T) {
	p := outboundkafka.NewAnalyticsPublisherWithWriter(nil, nil, goldenID1)
	encs, err := p.Encode(context.Background(), exhaustedEvent())
	if err != nil || len(encs) != 1 {
		t.Fatalf("Encode: %v, %d messages", err, len(encs))
	}
	if encs[0].Topic != outboundkafka.AnalyticsTopic || string(encs[0].Key) != "task-rep-1" {
		t.Fatalf("analytics topic/key mismatch: %s %q", encs[0].Topic, encs[0].Key)
	}
	e, data := decodeCE[map[string]any](t, encs[0].Value)
	assertJSONEqual(t, mustJSON(t, data), exhaustedData)
	if e.DataSchema() != "urn:warehouse:fulfillment-execution:analytics:TaskTransportExhausted:v1" {
		t.Fatalf("analytics dataschema mismatch: %s", e.DataSchema())
	}
}

func TestTaskTransportExhausted_IsInBothPublishContracts(t *testing.T) {
	w, w2 := &fakeWriter{}, &fakeAnalyticsWriter{}
	if err := outboundkafka.NewPublisherWithWriter(w, nil, nil, goldenID1).Publish(context.Background(), exhaustedEvent()); err != nil || len(w.msgs) != 1 {
		t.Fatalf("integration Publish must forward it: %v %d", err, len(w.msgs))
	}
	if err := outboundkafka.NewAnalyticsPublisherWithWriter(w2, nil, goldenID1).Publish(context.Background(), exhaustedEvent()); err != nil || len(w2.msgs) != 1 {
		t.Fatalf("analytics Publish must forward it: %v %d", err, len(w2.msgs))
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
