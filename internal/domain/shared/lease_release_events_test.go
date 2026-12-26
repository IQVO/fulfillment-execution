package shared_test

import (
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

func TestTaskLeaseReleased_CarriesTheFactAndNamesItself(t *testing.T) {
	ev := shared.NewTaskLeaseReleased("t1", "PICK", "S-12", shared.LeaseReleaseEquipmentSignedOff, eventNow)
	if ev.EventName() != "TaskLeaseReleased" || !ev.OccurredAt().Equal(eventNow) {
		t.Fatalf("name/time = %q %v", ev.EventName(), ev.OccurredAt())
	}
	if ev.TaskId != "t1" || ev.TaskType != "PICK" || ev.StationId != "S-12" || ev.Reason != shared.LeaseReleaseEquipmentSignedOff {
		t.Fatalf("fields = %+v", ev)
	}
}

func TestLeaseReleaseReasons_AreTheWireVocabulary(t *testing.T) {
	if shared.LeaseReleaseEquipmentUnavailable != "EQUIPMENT_UNAVAILABLE" || shared.LeaseReleaseEquipmentSignedOff != "EQUIPMENT_SIGNED_OFF" {
		t.Fatalf("reasons = %q, %q", shared.LeaseReleaseEquipmentUnavailable, shared.LeaseReleaseEquipmentSignedOff)
	}
}
