package usecases

import (
	"context"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// ReportPickShortage ends a PICK task the picker could not pick in full (ADR
// 0080): the task becomes SHORTED and PickShortReported is published instead
// of TaskCompleted. Reservation recovery stays manual and a consolidation
// waiting for the line keeps waiting.
type ReportPickShortage struct {
	Tasks     ports.TaskRepo
	Publisher ports.EventPublisher
	Clock     ports.Clock
	// UnitOfWork brackets Save + Publish atomically (ADR 0020).
	UnitOfWork ports.UnitOfWork
	// Batches, when non-nil, detaches the shorted stop from its work batch
	// and starts the next stop's work clock.
	Batches ports.WorkBatchRepo
	// Transport, when non-nil, returns a goods-to-person container, as a
	// completion does.
	Transport *RequestTransport
}

// Execute records the report of stationId on taskId.
func (uc *ReportPickShortage) Execute(ctx context.Context, taskId shared.TaskId, stationId shared.StationId, report task.PickShortageReport) error {
	now := uc.Clock.Now()
	var returnCmd *ports.TransportCommand
	err := atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		var err error
		returnCmd, err = uc.reportInTx(ctx, taskId, stationId, now, report)
		return err
	})
	if err != nil {
		return err
	}
	if returnCmd != nil {
		uc.Transport.Kick()
	}
	return nil
}

// reportInTx is the body of Execute inside the unit of work; it returns the
// container return it enqueued, if any.
func (uc *ReportPickShortage) reportInTx(ctx context.Context, taskId shared.TaskId, stationId shared.StationId, now time.Time, report task.PickShortageReport) (*ports.TransportCommand, error) {
	t, err := uc.Tasks.FindById(ctx, taskId)
	if err != nil {
		return nil, err
	}
	if t == nil {
		return nil, ErrTaskNotFound
	}
	if err := t.ReportPickShortage(stationId, now, report); err != nil {
		return nil, err
	}
	batchEvents, err := uc.leaveBatch(ctx, taskId, now)
	if err != nil {
		return nil, err
	}
	var returnCmd *ports.TransportCommand
	if uc.Transport != nil {
		if returnCmd, err = uc.Transport.PrepareReturn(t, stationId, now); err != nil {
			return nil, err
		}
	}
	if err := uc.Tasks.Save(ctx, t); err != nil {
		return nil, err
	}
	if returnCmd != nil {
		if err := uc.Transport.Commands.Enqueue(ctx, *returnCmd); err != nil {
			return nil, err
		}
	}
	events := []shared.DomainEvent{pickShortReportedFor(t, now)}
	return returnCmd, uc.Publisher.Publish(ctx, append(events, batchEvents...)...)
}

// leaveBatch detaches the shorted task from its open batch and, when a stop is
// still open, starts that stop's work clock (ADR 0064).
func (uc *ReportPickShortage) leaveBatch(ctx context.Context, taskId shared.TaskId, now time.Time) ([]shared.DomainEvent, error) {
	if uc.Batches == nil {
		return nil, nil
	}
	b, err := uc.Batches.FindOpenByTaskId(ctx, taskId)
	if err != nil || b == nil {
		return nil, err
	}
	events, err := detachBatchMember(ctx, uc.Batches, taskId, now)
	if err != nil {
		return nil, err
	}
	// The aggregate read above predates the detach, so skip the shorted stop.
	for _, m := range b.OpenMembers() {
		if m.TaskId == taskId {
			continue
		}
		next, err := uc.Tasks.FindById(ctx, m.TaskId)
		if err != nil || next == nil {
			return events, err
		}
		next.StartWork(now)
		return events, uc.Tasks.Save(ctx, next)
	}
	return events, nil
}

func pickShortReportedFor(t *task.Task, now time.Time) shared.PickShortReported {
	s := t.Shortage()
	requested := 0
	if p := t.PickPlan(); p != nil {
		requested = p.Quantity
	}
	return shared.NewPickShortReported(t.Id(), now, s.SKU, s.BinId, string(s.Reason), s.PickedQuantity, requested)
}
