package observability

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// needKey carries the equipment need (access:LIFT_HIGH, hu:pallet) on the
// derivation counter. It is a value of the closed capability vocabulary of
// ADR 0072, never an id.
const needKey = attribute.Key("equipment.need")

// releaseReasonKey carries why a lease was released: EQUIPMENT_UNAVAILABLE or
// EQUIPMENT_SIGNED_OFF (ADR 0076), a closed vocabulary, never an id.
const releaseReasonKey = attribute.Key("release.reason")

// EquipmentMetrics is the outbound adapter satisfying
// ports.EquipmentClaimObserver, ports.EquipmentNeedsObserver (ADR 0072), the
// release observer (ADR 0076) and the wait observer (ADR 0077): what the
// equipment rule did at claim time, at creation, at a release and in the stall
// sweep, as OTel counters. Task types and the need are the only attributes; no station,
// occupant, unit or task id ever becomes a label.
type EquipmentMetrics struct {
	refused       metric.Int64Counter
	wouldRefuse   metric.Int64Counter
	readFailed    metric.Int64Counter
	needDerived   metric.Int64Counter
	needsReadFail metric.Int64Counter
	leaseReleases metric.Int64Counter
	releaseWould  metric.Int64Counter
	waitReported  metric.Int64Counter
	waitWould     metric.Int64Counter
}

var (
	_ ports.EquipmentClaimObserver   = (*EquipmentMetrics)(nil)
	_ ports.EquipmentNeedsObserver   = (*EquipmentMetrics)(nil)
	_ ports.EquipmentReleaseObserver = (*EquipmentMetrics)(nil)
	_ ports.EquipmentWaitObserver    = (*EquipmentMetrics)(nil)
)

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
	needDerived, err := meter.Int64Counter("fulfillment.equipment.needs_derived",
		metric.WithDescription("Equipment needs the creation-time derivation found under `shadow` (nothing was stamped), by task type and need."),
		metric.WithUnit("{need}"))
	if err != nil {
		return nil, err
	}
	needsReadFail, err := meter.Int64Counter("fulfillment.equipment.needs_read_failures",
		metric.WithDescription("Creation-time derivations that could not read a layout copy: failed under `on`, skipped under `shadow`, by task type."),
		metric.WithUnit("{read}"))
	if err != nil {
		return nil, err
	}
	leaseReleases, err := meter.Int64Counter("fulfillment.equipment.lease_releases",
		metric.WithDescription("Leases returned to the pool because the equipment the task needs went away from the station (policy `on`), by task type and reason."),
		metric.WithUnit("{lease}"))
	if err != nil {
		return nil, err
	}
	releaseWould, err := meter.Int64Counter("fulfillment.equipment.releases_would_apply",
		metric.WithDescription("Leases policy `on` would have returned to the pool, counted under `shadow` (nothing was released), by task type and reason."),
		metric.WithUnit("{lease}"))
	if err != nil {
		return nil, err
	}
	waitReported, err := meter.Int64Counter("fulfillment.equipment.waits_reported",
		metric.WithDescription("Tasks the equipment wait sweep reported as waiting for equipment nobody at their site holds (policy `on`), by task type."),
		metric.WithUnit("{task}"))
	if err != nil {
		return nil, err
	}
	waitWould, err := meter.Int64Counter("fulfillment.equipment.waits_would_report",
		metric.WithDescription("Tasks policy `on` would consider stalled for equipment, counted under `shadow` on every pass that finds them uncovered (nothing was stored or published), by task type."),
		metric.WithUnit("{task}"))
	if err != nil {
		return nil, err
	}
	return &EquipmentMetrics{refused: refused, wouldRefuse: wouldRefuse, readFailed: readFailed, needDerived: needDerived, needsReadFail: needsReadFail,
		leaseReleases: leaseReleases, releaseWould: releaseWould, waitReported: waitReported, waitWould: waitWould}, nil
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

func (m *EquipmentMetrics) NeedDerived(ctx context.Context, taskType task.Type, need shared.Capability) {
	m.needDerived.Add(ctx, 1, metric.WithAttributes(taskTypeKey.String(string(taskType)), needKey.String(string(need))))
}

func (m *EquipmentMetrics) NeedsReadFailed(ctx context.Context, taskType task.Type) {
	m.needsReadFail.Add(ctx, 1, metric.WithAttributes(taskTypeKey.String(string(taskType))))
}

func (m *EquipmentMetrics) LeaseReleased(ctx context.Context, taskType task.Type, reason string) {
	m.leaseReleases.Add(ctx, 1, metric.WithAttributes(taskTypeKey.String(string(taskType)), releaseReasonKey.String(reason)))
}

func (m *EquipmentMetrics) ReleaseWouldApply(ctx context.Context, taskType task.Type, reason string) {
	m.releaseWould.Add(ctx, 1, metric.WithAttributes(taskTypeKey.String(string(taskType)), releaseReasonKey.String(reason)))
}

func (m *EquipmentMetrics) WaitReported(ctx context.Context, taskType task.Type) {
	m.waitReported.Add(ctx, 1, metric.WithAttributes(taskTypeKey.String(string(taskType))))
}

func (m *EquipmentMetrics) WaitWouldReport(ctx context.Context, taskType task.Type) {
	m.waitWould.Add(ctx, 1, metric.WithAttributes(taskTypeKey.String(string(taskType))))
}
