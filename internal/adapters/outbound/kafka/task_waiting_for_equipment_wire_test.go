package kafka_test

import (
	"context"
	"testing"
	"time"

	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

func waitingEvent(cpt time.Time) shared.TaskWaitingForEquipment {
	return shared.NewTaskWaitingForEquipment("task-rep-1", "REPLENISH", "WH1", []string{"hu:pallet", "access:LIFT_HIGH"}, cpt, goldenAt)
}

const waitingDataWithCPT = `{"task_id":"task-rep-1","task_type":"REPLENISH","site_id":"WH1",
	"missing_capabilities":["access:LIFT_HIGH","hu:pallet"],"cpt":"2026-09-30T16:00:00Z","reported_at":"2026-09-30T15:00:00Z"}`

const waitingDataNoCPT = `{"task_id":"task-rep-1","task_type":"REPLENISH","site_id":"WH1",
	"missing_capabilities":["access:LIFT_HIGH","hu:pallet"],"reported_at":"2026-09-30T15:00:00Z"}`

// The stall is announced on BOTH topics from the one domain event: the
// integration stream (type, dataschema :v1, keyed by the task id) and its
// analytics twin carry the same bytes.
func TestGolden_Integration_TaskWaitingForEquipment(t *testing.T) {
	for name, tc := range map[string]struct {
		cpt  time.Time
		data string
	}{
		"with a cpt":    {goldenAt.Add(time.Hour), waitingDataWithCPT},
		"without a cpt": {time.Time{}, waitingDataNoCPT},
	} {
		t.Run(name, func(t *testing.T) {
			p := outboundkafka.NewPublisherWithWriter(nil, nil, nil, goldenID1)
			encs, err := p.Encode(context.Background(), waitingEvent(tc.cpt))
			if err != nil || len(encs) != 1 {
				t.Fatalf("Encode: %v, %d messages", err, len(encs))
			}
			if encs[0].Topic != outboundkafka.Topic || encs[0].EventType != "com.warehouse.wes.fulfillment-execution.task.TaskWaitingForEquipment" {
				t.Fatalf("topic/type mismatch: %s %s", encs[0].Topic, encs[0].EventType)
			}
			if string(encs[0].Key) != "task-rep-1" {
				t.Fatalf("key must be the task id, got %q", encs[0].Key)
			}
			e, data := decodeCE[map[string]any](t, encs[0].Value)
			assertJSONEqual(t, mustJSON(t, data), tc.data)
			if e.DataSchema() != "urn:warehouse:fulfillment-execution:events:TaskWaitingForEquipment:v1" || e.Subject() != "task-rep-1" {
				t.Fatalf("dataschema/subject mismatch: %s %s", e.DataSchema(), e.Subject())
			}
			if !e.Time().Equal(goldenAt) {
				t.Fatalf("time must be the report instant, got %v", e.Time())
			}
		})
	}
}

func TestGolden_Analytics_TaskWaitingForEquipment(t *testing.T) {
	p := outboundkafka.NewAnalyticsPublisherWithWriter(nil, nil, goldenID1)
	encs, err := p.Encode(context.Background(), waitingEvent(goldenAt.Add(time.Hour)))
	if err != nil || len(encs) != 1 {
		t.Fatalf("Encode: %v, %d messages", err, len(encs))
	}
	if encs[0].Topic != outboundkafka.AnalyticsTopic || string(encs[0].Key) != "task-rep-1" ||
		encs[0].EventType != "com.warehouse.wes.fulfillment-execution.task.TaskWaitingForEquipment" {
		t.Fatalf("analytics topic/key/type mismatch: %s %q %s", encs[0].Topic, encs[0].Key, encs[0].EventType)
	}
	e, data := decodeCE[map[string]any](t, encs[0].Value)
	assertJSONEqual(t, mustJSON(t, data), waitingDataWithCPT)
	if e.DataSchema() != "urn:warehouse:fulfillment-execution:analytics:TaskWaitingForEquipment:v1" {
		t.Fatalf("analytics dataschema mismatch: %s", e.DataSchema())
	}
}

func TestTaskWaitingForEquipment_IsInBothPublishContracts(t *testing.T) {
	w, w2 := &fakeWriter{}, &fakeAnalyticsWriter{}
	if err := outboundkafka.NewPublisherWithWriter(w, nil, nil, goldenID1).Publish(context.Background(), waitingEvent(goldenAt)); err != nil || len(w.msgs) != 1 {
		t.Fatalf("integration Publish must forward it: %v %d", err, len(w.msgs))
	}
	if err := outboundkafka.NewAnalyticsPublisherWithWriter(w2, nil, goldenID1).Publish(context.Background(), waitingEvent(goldenAt)); err != nil || len(w2.msgs) != 1 {
		t.Fatalf("analytics Publish must forward it: %v %d", err, len(w2.msgs))
	}
}
