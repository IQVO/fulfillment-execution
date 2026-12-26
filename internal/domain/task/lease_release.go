package task

import (
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// ReleaseLease returns a Claimed task to Pending on behalf of the station
// that holds its ACTIVE lease, for a reason outside the task (the unit that
// gave the station its equipment left service, ADR 0072). It is the one way a
// live lease ends without the holder asking: the floor client renews its
// lease while its page is open, so expiry alone never frees such a task.
//
// Failures follow Complete and RenewLease so the same condition yields the
// same error everywhere, and none of them changes the task:
//   - a Completed task -> ErrAlreadyCompleted;
//   - not Claimed, or an EXPIRED lease (the sweep frees it) -> ErrNotClaimed;
//   - an active lease held by ANOTHER station -> ErrNotOwner.
//
// A second release finds nothing to release (ErrNotClaimed), so a redelivered
// event is idempotent by state.
func (t *Task) ReleaseLease(stationId shared.StationId, now time.Time) error {
	if t.status == Completed {
		return ErrAlreadyCompleted
	}
	if t.status != Claimed || t.lease == nil || t.lease.expired(now) {
		return ErrNotClaimed
	}
	if t.lease.StationId != stationId {
		return ErrNotOwner
	}
	t.status = Pending
	t.lease = nil
	t.endEquipmentWait()
	return nil
}
