package usecases

import (
	"context"
	"errors"
	"fmt"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

// FacilityLayoutChange is what one decoded facility-layout occurrence does to
// the local copy (ADR 0073).
type FacilityLayoutChange int

const (
	// AisleAccessDeclared replaces (or, when it carries neither field,
	// clears) the access profile of an aisle: AisleAccessProfileDeclared.
	AisleAccessDeclared FacilityLayoutChange = iota + 1
	// SlotHandlingUnitSet stores the handling unit of a slot:
	// LocationSlotHandlingUnitDeclared, or LocationSlotRegistered carrying
	// the optional field.
	SlotHandlingUnitSet
	// SlotRemoved deletes the row of a slot: LocationSlotDecommissioned.
	SlotRemoved
)

// FacilityLayoutRequest is one decoded facility-layout occurrence, already
// validated at the wire boundary: the CloudEvents id (the idempotency key)
// plus the change it carries. Aisle is read for AisleAccessDeclared, Slot for
// the two slot changes (HandlingUnit is ignored by SlotRemoved).
type FacilityLayoutRequest struct {
	EventId string
	Change  FacilityLayoutChange
	Aisle   ports.AisleAccessRecord
	Slot    ports.SlotHandlingUnitRecord
}

// ApplyFacilityLayoutEvent keeps this context's local copy of the
// facility-layout facts that decide what equipment a task needs current
// (ADR 0073). The processed-event claim and the copy write run inside ONE
// UnitOfWork, so a failure rolls the claim back with the effect and the
// redelivery re-applies it, the same atomic shape as ApplyProductClassified.
// An occurrence older than what the copy already holds for its key is a
// no-op, not an error (the stale-occurrence guard lives in the copy).
//
// It decides nothing about any task: the copy is read later, when a task is
// created, through ports.AisleAccessLookup and ports.SlotHandlingUnitLookup.
type ApplyFacilityLayoutEvent struct {
	Processed ports.ProcessedEvents
	Copy      ports.LayoutCopy
	// UnitOfWork brackets the claim and the write. Nil means no
	// transactional backing (the in-memory configuration): a failed write
	// then undoes the claim through ports.ProcessedEventReleaser so the
	// retry re-applies.
	UnitOfWork ports.UnitOfWork
}

// Execute applies req. A nil return means the occurrence is fully handled:
// newly applied, ignored as stale, or already applied by a prior delivery of
// the same CloudEvents id. A non-nil error is a transient failure; the caller
// retries the same message.
func (uc *ApplyFacilityLayoutEvent) Execute(ctx context.Context, req FacilityLayoutRequest) error {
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

func (uc *ApplyFacilityLayoutEvent) write(ctx context.Context, req FacilityLayoutRequest) error {
	switch req.Change {
	case AisleAccessDeclared:
		if _, err := uc.Copy.ReplaceAisleAccess(ctx, req.Aisle); err != nil {
			return fmt.Errorf("replace access profile of aisle %s: %w", req.Aisle.AisleId, err)
		}
	case SlotHandlingUnitSet:
		if _, err := uc.Copy.SetSlotHandlingUnit(ctx, req.Slot); err != nil {
			return fmt.Errorf("set handling unit of slot %s: %w", req.Slot.LocationCode, err)
		}
	case SlotRemoved:
		if _, err := uc.Copy.RemoveSlot(ctx, req.Slot.LocationCode, req.Slot.At); err != nil {
			return fmt.Errorf("remove slot %s: %w", req.Slot.LocationCode, err)
		}
	default:
		return fmt.Errorf("unknown facility-layout change %d for event %s", req.Change, req.EventId)
	}
	return nil
}
