package shared_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

func TestTaskWaitingForEquipment_CarriesTheFactAndNamesItself(t *testing.T) {
	cpt := eventNow.Add(time.Hour)
	ev := shared.NewTaskWaitingForEquipment("t1", "REPLENISH", "WH1", []string{"hu:pallet", "access:LIFT_HIGH"}, cpt, eventNow)
	if ev.EventName() != "TaskWaitingForEquipment" || !ev.OccurredAt().Equal(eventNow) {
		t.Fatalf("name/time = %q %v", ev.EventName(), ev.OccurredAt())
	}
	if ev.TaskId != "t1" || ev.TaskType != "REPLENISH" || ev.SiteId != "WH1" {
		t.Fatalf("fields = %+v", ev)
	}
	if want := []string{"access:LIFT_HIGH", "hu:pallet"}; !reflect.DeepEqual(ev.Missing, want) {
		t.Fatalf("missing = %v, want the sorted %v", ev.Missing, want)
	}
	if ev.CPT == nil || !ev.CPT.Equal(cpt) {
		t.Fatalf("cpt = %v, want %v", ev.CPT, cpt)
	}
}

func TestTaskWaitingForEquipment_CopiesTheMissingList(t *testing.T) {
	in := []string{"b", "a"}
	ev := shared.NewTaskWaitingForEquipment("t1", "PICK", "WH1", in, eventNow, eventNow)
	in[0] = "mutated"
	if ev.Missing[0] != "a" || ev.Missing[1] != "b" {
		t.Fatalf("the event must own its list, got %v", ev.Missing)
	}
}

func TestTaskWaitingForEquipment_NoCPTIsOmitted(t *testing.T) {
	ev := shared.NewTaskWaitingForEquipment("t1", "PICK", "WH1", []string{"access:STEP"}, time.Time{}, eventNow)
	if ev.CPT != nil {
		t.Fatalf("a zero CPT must be absent, got %v", ev.CPT)
	}
}
