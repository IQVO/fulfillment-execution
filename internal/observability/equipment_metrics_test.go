package observability_test

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/claudioed/fulfillment-execution/internal/domain/task"
	"github.com/claudioed/fulfillment-execution/internal/observability"
)

func sumPoints(t *testing.T, m metricdata.Metrics) []metricdata.DataPoint[int64] {
	t.Helper()
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("%s is %T, want an int64 sum", m.Name, m.Data)
	}
	return sum.DataPoints
}

func TestEquipmentMetrics_CountsRefusalsWouldRefusalsAndReadFailures(t *testing.T) {
	reader := installTestMeterProvider(t)
	m, err := observability.NewEquipmentMetrics()
	if err != nil {
		t.Fatalf("NewEquipmentMetrics: %v", err)
	}
	ctx := context.Background()
	m.ClaimRefused(ctx, task.Pick)
	m.ClaimRefused(ctx, task.Pick)
	m.ClaimRefused(ctx, task.Replenish)
	m.ClaimWouldRefuse(ctx, task.Relocate)
	m.GrantsReadFailed(ctx)

	byType := map[string]int64{}
	for _, dp := range sumPoints(t, findMetric(t, reader, "fulfillment.equipment.claim_refusals")) {
		v, ok := dp.Attributes.Value(attribute.Key("task.type"))
		if !ok {
			t.Fatalf("refusal point without task.type: %v", dp.Attributes)
		}
		byType[v.AsString()] = dp.Value
	}
	if byType["PICK"] != 2 || byType["REPLENISH"] != 1 {
		t.Errorf("refusals by type = %v, want PICK 2 and REPLENISH 1", byType)
	}
	if pts := sumPoints(t, findMetric(t, reader, "fulfillment.equipment.claim_would_refuse")); len(pts) != 1 || pts[0].Value != 1 {
		t.Errorf("would-refuse points = %v, want one of 1", pts)
	}
	if pts := sumPoints(t, findMetric(t, reader, "fulfillment.equipment.grants_read_failures")); len(pts) != 1 || pts[0].Value != 1 {
		t.Errorf("read-failure points = %v, want one of 1", pts)
	}
}
