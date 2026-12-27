package kafka_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// TestPickShortReportedWire pins the CloudEvents bytes of a short pick (ADR
// 0080): no station and no worker, and the optional fields omitted when the
// task knows nothing about them.
func TestPickShortReportedWire(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	tasks := memory.NewTaskRepo()
	full := task.New("t-1", task.Pick, shared.NewCPT(at), "ORD-1-line-2", shared.NewCapabilitySet(), false, false).
		WithSourceOrderId("ORD-1").WithSourceLineNo(2).WithOrderSiteId("WH1")
	bare := task.New("t-2", task.Pick, shared.NewCPT(at), "wu-2", shared.NewCapabilitySet(), false, false)
	for _, tk := range []*task.Task{full, bare} {
		if err := tasks.Save(ctx, tk); err != nil {
			t.Fatal(err)
		}
	}
	p := outboundkafka.NewPublisherWithWriter(nil, tasks, nil, func() string { return "evt-1" })

	for id, c := range map[string]struct {
		requested int
		want      string
	}{
		"t-1": {6, `{"task_id":"t-1","sku":"SKU-1","bin":"BIN-1","reason":"INSUFFICIENT","picked_quantity":0,"requested_quantity":6,"order_ref":"ORD-1","line_no":2,"site_id":"WH1","work_unit_id":"ORD-1-line-2"}`},
		"t-2": {0, `{"task_id":"t-2","sku":"SKU-1","bin":"BIN-1","reason":"INSUFFICIENT","picked_quantity":0,"work_unit_id":"wu-2"}`},
	} {
		encs, err := p.Encode(ctx, shared.NewPickShortReported(shared.TaskId(id), at, "SKU-1", "BIN-1", "INSUFFICIENT", 0, c.requested))
		if err != nil || len(encs) != 1 {
			t.Fatalf("%s: %d messages, %v", id, len(encs), err)
		}
		var env struct {
			SpecVersion string          `json:"specversion"`
			Type        string          `json:"type"`
			Subject     string          `json:"subject"`
			DataSchema  string          `json:"dataschema"`
			Data        json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(encs[0].Value, &env); err != nil {
			t.Fatal(err)
		}
		if env.SpecVersion != "1.0" || env.Type != "com.warehouse.wes.fulfillment-execution.task.PickShortReported" ||
			env.Subject != id || string(encs[0].Key) != id || encs[0].Topic != outboundkafka.Topic ||
			env.DataSchema != "urn:warehouse:fulfillment-execution:events:PickShortReported:v1" {
			t.Fatalf("%s: envelope %+v", id, env)
		}
		if string(env.Data) != c.want {
			t.Fatalf("%s: data = %s, want %s", id, env.Data, c.want)
		}
	}
}
