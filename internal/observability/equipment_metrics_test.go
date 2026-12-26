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

func TestEquipmentMetrics_CountsDerivedNeedsAndFailedReads(t *testing.T) {
	reader := installTestMeterProvider(t)
	m, err := observability.NewEquipmentMetrics()
	if err != nil {
		t.Fatalf("NewEquipmentMetrics: %v", err)
	}
	ctx := context.Background()
	m.NeedDerived(ctx, task.Replenish, "access:LIFT_HIGH")
	m.NeedDerived(ctx, task.Replenish, "access:LIFT_HIGH")
	m.NeedDerived(ctx, task.Replenish, "hu:pallet")
	m.NeedDerived(ctx, task.Pick, "access:STEP")
	m.NeedsReadFailed(ctx, task.Relocate)

	got := map[string]int64{}
	for _, dp := range sumPoints(t, findMetric(t, reader, "fulfillment.equipment.needs_derived")) {
		typ, _ := dp.Attributes.Value(attribute.Key("task.type"))
		need, ok := dp.Attributes.Value(attribute.Key("equipment.need"))
		if !ok {
			t.Fatalf("derived point without equipment.need: %v", dp.Attributes)
		}
		got[typ.AsString()+" "+need.AsString()] = dp.Value
	}
	want := map[string]int64{"REPLENISH access:LIFT_HIGH": 2, "REPLENISH hu:pallet": 1, "PICK access:STEP": 1}
	if len(got) != len(want) {
		t.Fatalf("derived = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("derived[%s] = %d, want %d", k, got[k], v)
		}
	}
	pts := sumPoints(t, findMetric(t, reader, "fulfillment.equipment.needs_read_failures"))
	if len(pts) != 1 || pts[0].Value != 1 {
		t.Fatalf("read-failure points = %v, want one of 1", pts)
	}
	if typ, _ := pts[0].Attributes.Value(attribute.Key("task.type")); typ.AsString() != "RELOCATE" {
		t.Errorf("read failure labelled %q, want RELOCATE", typ.AsString())
	}
}

func TestEquipmentMetrics_CountsLeaseReleasesAndWouldBeReleases(t *testing.T) {
	reader := installTestMeterProvider(t)
	m, err := observability.NewEquipmentMetrics()
	if err != nil {
		t.Fatalf("NewEquipmentMetrics: %v", err)
	}
	ctx := context.Background()
	m.LeaseReleased(ctx, task.Replenish, "EQUIPMENT_UNAVAILABLE")
	m.LeaseReleased(ctx, task.Replenish, "EQUIPMENT_UNAVAILABLE")
	m.LeaseReleased(ctx, task.Pick, "EQUIPMENT_SIGNED_OFF")
	m.ReleaseWouldApply(ctx, task.Relocate, "EQUIPMENT_SIGNED_OFF")

	read := func(name string) map[string]int64 {
		got := map[string]int64{}
		for _, dp := range sumPoints(t, findMetric(t, reader, name)) {
			typ, ok1 := dp.Attributes.Value(attribute.Key("task.type"))
			reason, ok2 := dp.Attributes.Value(attribute.Key("release.reason"))
			if !ok1 || !ok2 || dp.Attributes.Len() != 2 {
				t.Fatalf("%s point attributes = %v, want exactly task.type and release.reason", name, dp.Attributes)
			}
			got[typ.AsString()+" "+reason.AsString()] = dp.Value
		}
		return got
	}
	released := read("fulfillment.equipment.lease_releases")
	if released["REPLENISH EQUIPMENT_UNAVAILABLE"] != 2 || released["PICK EQUIPMENT_SIGNED_OFF"] != 1 || len(released) != 2 {
		t.Errorf("lease_releases = %v", released)
	}
	would := read("fulfillment.equipment.releases_would_apply")
	if would["RELOCATE EQUIPMENT_SIGNED_OFF"] != 1 || len(would) != 1 {
		t.Errorf("releases_would_apply = %v", would)
	}
}

func TestEquipmentMetrics_CountsReportedAndWouldReportWaits(t *testing.T) {
	reader := installTestMeterProvider(t)
	m, err := observability.NewEquipmentMetrics()
	if err != nil {
		t.Fatalf("NewEquipmentMetrics: %v", err)
	}
	ctx := context.Background()
	m.WaitReported(ctx, task.Replenish)
	m.WaitReported(ctx, task.Replenish)
	m.WaitReported(ctx, task.Pick)
	m.WaitWouldReport(ctx, task.Relocate)

	byType := map[string]int64{}
	for _, dp := range sumPoints(t, findMetric(t, reader, "fulfillment.equipment.waits_reported")) {
		v, ok := dp.Attributes.Value(attribute.Key("task.type"))
		if !ok || dp.Attributes.Len() != 1 {
			t.Fatalf("waits_reported must carry task.type only, got %v", dp.Attributes)
		}
		byType[v.AsString()] = dp.Value
	}
	if byType["REPLENISH"] != 2 || byType["PICK"] != 1 || len(byType) != 2 {
		t.Errorf("reported by type = %v, want REPLENISH 2 and PICK 1", byType)
	}
	pts := sumPoints(t, findMetric(t, reader, "fulfillment.equipment.waits_would_report"))
	if len(pts) != 1 || pts[0].Value != 1 {
		t.Errorf("would-report points = %v, want one of 1", pts)
	}
}
