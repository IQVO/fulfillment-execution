package usecases

import (
	"context"
	"errors"
	"fmt"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

// EquipmentChange is what one decoded equipment-management occurrence does to
// the local copy (ADR 0074).
type EquipmentChange int

const (
	// EquipmentUnitStatusChanged stores the status and version of a unit:
	// EquipmentAvailabilityChanged.
	EquipmentUnitStatusChanged EquipmentChange = iota + 1
	// EquipmentSessionStarted stores an open session and the unit status the
	// sign-on carries: EquipmentSignedOn.
	EquipmentSessionStarted
	// EquipmentSessionEnded ends a session and stores the unit status the
	// sign-off carries: EquipmentSignedOff.
	EquipmentSessionEnded
)

// EquipmentRequest is one decoded equipment-management occurrence, already
// validated at the wire boundary: the CloudEvents id (the idempotency key)
// plus the change it carries. Unit is read for every change, Start for
// EquipmentSessionStarted and End for EquipmentSessionEnded.
type EquipmentRequest struct {
	EventId string
	Change  EquipmentChange
	Unit    ports.EquipmentUnitStatus
	Start   ports.EquipmentSessionStart
	End     ports.EquipmentSessionEnd
}

// ApplyEquipmentEvent keeps this context's local copy of the equipment facts
// that decide what the person at a station holds current (ADR 0074). The
// processed-event claim and the writes run inside ONE UnitOfWork, so a failure
// rolls the claim back with the effect and the redelivery re-applies it, the
// same atomic shape as ApplyFacilityLayoutEvent. A status older than the
// version the copy holds is a no-op, not an error (the guard lives in the
// copy), and a session is found by its id, never by unit and associate.
//
// It decides nothing about any task: the copy is read at claim time through
// ports.EquipmentGrants.
type ApplyEquipmentEvent struct {
	Processed ports.ProcessedEvents
	Copy      ports.EquipmentCopy
	// UnitOfWork brackets the claim and the writes. Nil means no
	// transactional backing (the in-memory configuration): a failed write
	// then undoes the claim through ports.ProcessedEventReleaser so the
	// retry re-applies.
	UnitOfWork ports.UnitOfWork
}

// Execute applies req. A nil return means the occurrence is fully handled:
// newly applied, ignored as stale, or already applied by a prior delivery of
// the same CloudEvents id. A non-nil error is a transient failure; the caller
// retries the same message.
func (uc *ApplyEquipmentEvent) Execute(ctx context.Context, req EquipmentRequest) error {
	marked := false
	err := atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		isNew, err := uc.Processed.MarkProcessed(ctx, req.EventId)
		if err != nil {
			return fmt.Errorf("mark processed %s: %w", req.EventId, err)
		}
		if !isNew {
			return nil
		}
		marked = true
		return uc.write(ctx, req)
	})
	if err == nil {
		return nil
	}
	if uc.UnitOfWork == nil && marked {
		if releaser, ok := uc.Processed.(ports.ProcessedEventReleaser); ok {
			if relErr := releaser.ReleaseProcessed(ctx, req.EventId); relErr != nil {
				return errors.Join(err, fmt.Errorf("release processed-event mark %s: %w", req.EventId, relErr))
			}
		}
	}
	return err
}

func (uc *ApplyEquipmentEvent) write(ctx context.Context, req EquipmentRequest) error {
	switch req.Change {
	case EquipmentUnitStatusChanged:
	case EquipmentSessionStarted:
		if _, err := uc.Copy.StartSession(ctx, req.Start); err != nil {
			return fmt.Errorf("start session %s: %w", req.Start.SessionId, err)
		}
	case EquipmentSessionEnded:
		if _, err := uc.Copy.EndSession(ctx, req.End); err != nil {
			return fmt.Errorf("end session %s: %w", req.End.SessionId, err)
		}
	default:
		return fmt.Errorf("unknown equipment change %d for event %s", req.Change, req.EventId)
	}
	if _, err := uc.Copy.RecordUnitStatus(ctx, req.Unit); err != nil {
		return fmt.Errorf("record status of unit %s: %w", req.Unit.UnitId, err)
	}
	return nil
}
