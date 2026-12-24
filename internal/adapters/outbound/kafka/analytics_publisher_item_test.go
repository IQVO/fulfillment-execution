package kafka_test

import (
	"context"
	"testing"
	"time"

	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// ADR 0069: the per-scan ItemPicked rides the existing analytics v1 type with
// OPTIONAL additive fields; the thin legacy form stays byte-identical.

func publishItemPicked(t *testing.T, repo fakeTaskRepo, e shared.ItemPicked) map[string]any {
	t.Helper()
	w := &fakeAnalyticsWriter{}
	p := outboundkafka.NewAnalyticsPublisherWithWriter(w, repo, func() string { return "evt" })
	if err := p.Publish(context.Background(), e); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(w.msgs) != 1 {
		t.Fatalf("got %d messages, want 1", len(w.msgs))
	}
	_, data := decodeCE[map[string]any](t, w.msgs[0].Value)
	return data
}

var scanDetail = shared.ItemPickedScan{SKU: "SKU-1", GTIN: "00012345678905", Level: "EACH", AddedEaches: 2, PickedEaches: 5, PlannedEaches: 6}

func TestAnalyticsPublisher_ItemPickedScan_CarriesTheScanFields(t *testing.T) {
	data := publishItemPicked(t, fakeTaskRepo{taskType: task.Pick, found: true, sourceLineNo: 3},
		shared.NewItemPickedScan("t1", time.Now(), scanDetail))
	want := map[string]any{
		"task_id": "t1", "task_type": "PICK", "sku": "SKU-1", "gtin": "00012345678905", "level": "EACH",
		"added_eaches": float64(2), "picked_eaches": float64(5), "planned_eaches": float64(6),
		"order_ref": "order-1", "line_no": float64(3),
	}
	if len(data) != len(want) {
		t.Fatalf("data = %v, want exactly %v", data, want)
	}
	for k, v := range want {
		if data[k] != v {
			t.Errorf("%s = %v, want %v", k, data[k], v)
		}
	}
}

func TestAnalyticsPublisher_ItemPickedScan_OmitsUnknownOptionalFields(t *testing.T) {
	// No source order, no line and no catalogue facts: v1's required fields
	// remain; every optional field is omitted rather than emitted empty/zero.
	data := publishItemPicked(t, fakeTaskRepo{taskType: task.Pick, found: true, noSourceOrder: true},
		shared.NewItemPickedScan("t1", time.Now(), shared.ItemPickedScan{AddedEaches: 1, PickedEaches: 1, PlannedEaches: 1}))
	for _, k := range []string{"sku", "gtin", "level", "order_ref", "line_no"} {
		if _, present := data[k]; present {
			t.Errorf("%s present (%v), want omitted: %v", k, data[k], data)
		}
	}
	if data["task_id"] != "t1" || data["task_type"] != "PICK" {
		t.Errorf("required fields missing: %v", data)
	}
}

func TestAnalyticsPublisher_ItemPickedThinForm_StaysByteIdentical(t *testing.T) {
	data := publishItemPicked(t, fakeTaskRepo{taskType: task.Pick, found: true, sourceLineNo: 3},
		shared.NewItemPicked("t1", time.Now()))
	if len(data) != 2 || data["task_id"] != "t1" || data["task_type"] != "PICK" {
		t.Fatalf("thin ItemPicked data = %v, want only task_id and task_type", data)
	}
}
