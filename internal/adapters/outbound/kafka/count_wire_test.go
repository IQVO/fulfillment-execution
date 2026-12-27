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

// TestCountTaskCompletedWire pins the data bytes inventory-storage books a
// count from (ADR 0081): counted_quantity 0 is on the wire.
func TestCountTaskCompletedWire(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	tasks := memory.NewTaskRepo()
	tk := task.NewCountTask("t-1", shared.NewCPT(at), "count-ct-1", shared.NewCapabilitySet(), task.CountWork{CountTaskId: "ct-1", Bin: "BIN-1", SKU: "SKU-1"})
	if err := tasks.Save(ctx, tk); err != nil {
		t.Fatal(err)
	}
	p := outboundkafka.NewPublisherWithWriter(nil, tasks, memory.NewStationRepo(), func() string { return "evt-1" })

	encs, err := p.Encode(ctx, shared.NewCountTaskCompleted("t-1", "s-1", at, shared.TaskCount{Ref: "ct-1", Bin: "BIN-1", SKU: "SKU-1"}))
	if err != nil || len(encs) != 1 {
		t.Fatalf("%d messages, %v", len(encs), err)
	}
	var env struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(encs[0].Value, &env); err != nil {
		t.Fatal(err)
	}
	want := `{"task_id":"t-1","station_id":"s-1","work_unit_id":"count-ct-1","task_type":"COUNT","sku":"SKU-1","from_bin":"BIN-1","count_ref":"ct-1","counted_quantity":0}`
	if string(env.Data) != want {
		t.Fatalf("data = %s, want %s", env.Data, want)
	}
}
