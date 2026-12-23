package observability

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// EquipmentMetrics is the outbound adapter satisfying
// ports.EquipmentClaimObserver (ADR 0072): what the equipment rule did at
// claim time, as OTel counters. Task types and nothing else are attributes;
// no station, occupant or unit id ever becomes a label.
type EquipmentMetrics struct {
	refused     metric.Int64Counter
	wouldRefuse metric.Int64Counter
	readFailed  metric.Int64Counter
}

var _ ports.EquipmentClaimObserver = (*EquipmentMetrics)(nil)

// NewEquipmentMetrics creates the counters on the global MeterProvider.
func NewEquipmentMetrics() (*EquipmentMetrics, error) {
	meter := otel.Meter(InstrumentationName)
	refused, err := meter.Int64Counter("fulfillment.equipment.claim_refusals",
		metric.WithDescription("Claims refused with equipment-required, by the type of the task whose needs were named."),
		metric.WithUnit("{claim}"))
	if err != nil {
		return nil, err
	}
	wouldRefuse, err := meter.Int64Counter("fulfillment.equipment.claim_would_refuse",
		metric.WithDescription("Claims the equipment policy `on` would have refused, counted under `shadow`, by task type."),
		metric.WithUnit("{claim}"))
	if err != nil {
		return nil, err
	}
	readFailed, err := meter.Int64Counter("fulfillment.equipment.grants_read_failures",
		metric.WithDescription("Equipment grants reads that failed at claim time; the claim went on with the registered capabilities."),
		metric.WithUnit("{read}"))
	if err != nil {
		return nil, err
	}
	return &EquipmentMetrics{refused: refused, wouldRefuse: wouldRefuse, readFailed: readFailed}, nil
}

func (m *EquipmentMetrics) ClaimRefused(ctx context.Context, taskType task.Type) {
	m.refused.Add(ctx, 1, metric.WithAttributes(taskTypeKey.String(string(taskType))))
}

func (m *EquipmentMetrics) ClaimWouldRefuse(ctx context.Context, taskType task.Type) {
	m.wouldRefuse.Add(ctx, 1, metric.WithAttributes(taskTypeKey.String(string(taskType))))
}

func (m *EquipmentMetrics) GrantsReadFailed(ctx context.Context) {
	m.readFailed.Add(ctx, 1)
}
