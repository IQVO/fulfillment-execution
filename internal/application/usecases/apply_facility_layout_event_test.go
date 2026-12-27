package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/layoutcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

var layoutT0 = time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)

const (
	layoutAisle = "WH1-STOR-AMB-A07"
	layoutSlot  = "WH1-STOR-AMB-A07-03-06-B"
)

func aisleEvent(eventId, class string, levels map[string]string, at time.Time) usecases.FacilityLayoutRequest {
	return usecases.FacilityLayoutRequest{EventId: eventId, Change: usecases.AisleAccessDeclared,
		Aisle: ports.AisleAccessRecord{AisleId: layoutAisle, SiteCode: "WH1", AccessClass: class, LevelAccess: levels, DeclaredAt: at}}
}

func slotEvent(eventId string, change usecases.FacilityLayoutChange, unit string, at time.Time) usecases.FacilityLayoutRequest {
	return usecases.FacilityLayoutRequest{EventId: eventId, Change: change,
		Slot: ports.SlotHandlingUnitRecord{LocationCode: layoutSlot, HandlingUnit: unit, At: at}}
}

// failingLayoutCopy fails every write with errFake and counts the calls.
type failingLayoutCopy struct{ calls int }

func (f *failingLayoutCopy) ReplaceAisleAccess(context.Context, ports.AisleAccessRecord) (bool, error) {
	f.calls++
	return false, errFake
}

func (f *failingLayoutCopy) SetSlotHandlingUnit(context.Context, ports.SlotHandlingUnitRecord) (bool, error) {
	f.calls++
	return false, errFake
}

func (f *failingLayoutCopy) RemoveSlot(context.Context, string, time.Time) (bool, error) {
	f.calls++
	return false, errFake
}

func TestApplyFacilityLayoutEvent_AisleDeclaredReplacedAndCleared(t *testing.T) {
	ctx := context.Background()
	store := layoutcopy.NewMemoryStore()
	uc := &usecases.ApplyFacilityLayoutEvent{Processed: memory.NewProcessedEventsRepo(), Copy: store}

	must1(t, uc.Execute(ctx, aisleEvent("e1", "LIFT_LOW", map[string]string{"06": "LIFT_HIGH"}, layoutT0)))
	p, ok, _ := store.AccessProfileOf(ctx, layoutAisle)
	if !ok || p.AccessClass != "LIFT_LOW" || p.LevelAccess["06"] != "LIFT_HIGH" {
		t.Fatalf("profile = %+v, %v; want the declared state", p, ok)
	}

	must1(t, uc.Execute(ctx, aisleEvent("e2", "", map[string]string{"02": "STEP"}, layoutT0.Add(time.Minute))))
	p, _, _ = store.AccessProfileOf(ctx, layoutAisle)
	if p.AccessClass != "" || len(p.LevelAccess) != 1 || p.LevelAccess["02"] != "STEP" {
		t.Fatalf("profile = %+v; the second declaration replaces the first", p)
	}

	must1(t, uc.Execute(ctx, aisleEvent("e3", "", nil, layoutT0.Add(2*time.Minute))))
	if _, ok, _ := store.AccessProfileOf(ctx, layoutAisle); ok {
		t.Fatal("a declaration with neither field must delete the row")
	}
}

func TestApplyFacilityLayoutEvent_SlotUnitSetAndDecommissioned(t *testing.T) {
	ctx := context.Background()
	store := layoutcopy.NewMemoryStore()
	uc := &usecases.ApplyFacilityLayoutEvent{Processed: memory.NewProcessedEventsRepo(), Copy: store}

	must1(t, uc.Execute(ctx, slotEvent("s1", usecases.SlotHandlingUnitSet, "CASE", layoutT0)))
	must1(t, uc.Execute(ctx, slotEvent("s2", usecases.SlotHandlingUnitSet, "PALLET", layoutT0.Add(time.Minute))))
	if u, ok, _ := store.HandlingUnitOf(ctx, layoutSlot); !ok || u != "PALLET" {
		t.Fatalf("unit = %q, %v; want PALLET", u, ok)
	}
	must1(t, uc.Execute(ctx, slotEvent("s3", usecases.SlotRemoved, "", layoutT0.Add(2*time.Minute))))
	if _, ok, _ := store.HandlingUnitOf(ctx, layoutSlot); ok {
		t.Fatal("a decommissioned slot must leave no row")
	}
}

// Out of order: an occurrence older than the stored one is a no-op, never an
// error, never an overwrite (the redelivery of an old fact after a new one).
func TestApplyFacilityLayoutEvent_StaleOccurrenceIsIgnoredWithoutError(t *testing.T) {
	ctx := context.Background()
	store := layoutcopy.NewMemoryStore()
	uc := &usecases.ApplyFacilityLayoutEvent{Processed: memory.NewProcessedEventsRepo(), Copy: store}

	must1(t, uc.Execute(ctx, aisleEvent("a-new", "LIFT_HIGH", nil, layoutT0.Add(time.Hour))))
	must1(t, uc.Execute(ctx, aisleEvent("a-old", "STEP", nil, layoutT0)))
	must1(t, uc.Execute(ctx, aisleEvent("a-old-clear", "", nil, layoutT0.Add(time.Minute))))
	if p, ok, _ := store.AccessProfileOf(ctx, layoutAisle); !ok || p.AccessClass != "LIFT_HIGH" {
		t.Fatalf("profile = %+v, %v; a stale event changed the copy", p, ok)
	}

	must1(t, uc.Execute(ctx, slotEvent("s-new", usecases.SlotHandlingUnitSet, "PALLET", layoutT0.Add(time.Hour))))
	must1(t, uc.Execute(ctx, slotEvent("s-old", usecases.SlotHandlingUnitSet, "EACH", layoutT0)))
	must1(t, uc.Execute(ctx, slotEvent("s-old-rm", usecases.SlotRemoved, "", layoutT0)))
	if u, ok, _ := store.HandlingUnitOf(ctx, layoutSlot); !ok || u != "PALLET" {
		t.Fatalf("unit = %q, %v; a stale event changed the copy", u, ok)
	}
}

// At-least-once delivery: a redelivery of the same CloudEvents id has
// exactly one effect, for every kind.
func TestApplyFacilityLayoutEvent_DuplicateCloudEventIdHasOneEffect(t *testing.T) {
	ctx := context.Background()
	for name, req := range map[string]usecases.FacilityLayoutRequest{
		"aisle":   aisleEvent("dup-a", "LIFT_LOW", nil, layoutT0),
		"slot":    slotEvent("dup-s", usecases.SlotHandlingUnitSet, "PALLET", layoutT0),
		"removal": slotEvent("dup-r", usecases.SlotRemoved, "", layoutT0),
	} {
		t.Run(name, func(t *testing.T) {
			spy := &countingLayoutCopy{LayoutCopy: layoutcopy.NewMemoryStore()}
			uc := &usecases.ApplyFacilityLayoutEvent{Processed: memory.NewProcessedEventsRepo(), Copy: spy}
			for i := 0; i < 3; i++ {
				must1(t, uc.Execute(ctx, req))
			}
			if spy.calls != 1 {
				t.Fatalf("the copy was written %d times, want exactly 1 (dedupe on the CloudEvents id)", spy.calls)
			}
		})
	}
}

type countingLayoutCopy struct {
	ports.LayoutCopy
	calls int
}

func (c *countingLayoutCopy) ReplaceAisleAccess(ctx context.Context, r ports.AisleAccessRecord) (bool, error) {
	c.calls++
	return c.LayoutCopy.ReplaceAisleAccess(ctx, r)
}

func (c *countingLayoutCopy) SetSlotHandlingUnit(ctx context.Context, r ports.SlotHandlingUnitRecord) (bool, error) {
	c.calls++
	return c.LayoutCopy.SetSlotHandlingUnit(ctx, r)
}

func (c *countingLayoutCopy) RemoveSlot(ctx context.Context, code string, at time.Time) (bool, error) {
	c.calls++
	return c.LayoutCopy.RemoveSlot(ctx, code, at)
}

// Without a UnitOfWork a failed write undoes the processed-event claim, so
// the retry of the same event applies instead of being lost.
func TestApplyFacilityLayoutEvent_FailedWriteReleasesTheClaim(t *testing.T) {
	ctx := context.Background()
	for name, req := range map[string]usecases.FacilityLayoutRequest{
		"aisle":   aisleEvent("f-a", "LIFT_LOW", nil, layoutT0),
		"slot":    slotEvent("f-s", usecases.SlotHandlingUnitSet, "PALLET", layoutT0),
		"removal": slotEvent("f-r", usecases.SlotRemoved, "", layoutT0),
	} {
		t.Run(name, func(t *testing.T) {
			processed := memory.NewProcessedEventsRepo()
			uc := &usecases.ApplyFacilityLayoutEvent{Processed: processed, Copy: &failingLayoutCopy{}}
			if err := uc.Execute(ctx, req); !errors.Is(err, errFake) {
				t.Fatalf("err = %v, want the write failure", err)
			}
			if isNew, _ := processed.MarkProcessed(ctx, req.EventId); !isNew {
				t.Fatal("the failed apply must release the processed-event claim (no UnitOfWork)")
			}
		})
	}
}

func TestApplyFacilityLayoutEvent_ProcessedStoreFailureSurfacesAndWritesNothing(t *testing.T) {
	spy := &failingLayoutCopy{}
	uc := &usecases.ApplyFacilityLayoutEvent{Processed: failingProcessed{err: errFake}, Copy: spy}
	if err := uc.Execute(context.Background(), aisleEvent("p", "LIFT_LOW", nil, layoutT0)); !errors.Is(err, errFake) {
		t.Fatalf("err = %v, want the mark failure", err)
	}
	if spy.calls != 0 {
		t.Fatalf("the copy was written %d times after a failed claim", spy.calls)
	}
}

func TestApplyFacilityLayoutEvent_RunsInsideTheUnitOfWork(t *testing.T) {
	uow := &recordingUoW{}
	uc := &usecases.ApplyFacilityLayoutEvent{Processed: memory.NewProcessedEventsRepo(), Copy: layoutcopy.NewMemoryStore(), UnitOfWork: uow}
	must1(t, uc.Execute(context.Background(), aisleEvent("u", "LIFT_LOW", nil, layoutT0)))
	if uow.calls != 1 {
		t.Fatalf("UnitOfWork.Execute called %d times, want 1 (the claim and the write commit together)", uow.calls)
	}
}

func TestApplyFacilityLayoutEvent_UnknownChangeIsRefused(t *testing.T) {
	uc := &usecases.ApplyFacilityLayoutEvent{Processed: memory.NewProcessedEventsRepo(), Copy: layoutcopy.NewMemoryStore()}
	err := uc.Execute(context.Background(), usecases.FacilityLayoutRequest{EventId: "x", Change: usecases.FacilityLayoutChange(99)})
	if err == nil {
		t.Fatal("an unknown change kind must be refused, not silently marked processed")
	}
}

// Property: for any interleaving of declarations of one aisle, the copy ends
// holding the declaration with the greatest instant, whatever the order the
// events arrive in (the guard makes the apply order-insensitive).
func TestPropApplyFacilityLayoutEvent_AnyDeliveryOrderEndsAtTheNewestDeclaration(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 8).Draw(t, "n")
		classes := []string{"", "STEP", "LIFT_LOW", "LIFT_HIGH", "VNA"}
		events := make([]usecases.FacilityLayoutRequest, n)
		for i := range events {
			class := rapid.SampledFrom(classes).Draw(t, "class")
			var levels map[string]string
			if class == "" || rapid.Bool().Draw(t, "levels") {
				levels = map[string]string{"06": rapid.SampledFrom(classes[1:]).Draw(t, "level")}
			}
			// distinct instants, so "newest" is unambiguous
			events[i] = aisleEvent("ev-"+string(rune('a'+i)), class, levels, layoutT0.Add(time.Duration(i)*time.Minute))
		}
		order := rapid.Permutation(events).Draw(t, "order")

		got := layoutcopy.NewMemoryStore()
		uc := &usecases.ApplyFacilityLayoutEvent{Processed: memory.NewProcessedEventsRepo(), Copy: got}
		for _, ev := range order {
			if err := uc.Execute(context.Background(), ev); err != nil {
				t.Fatalf("apply: %v", err)
			}
		}
		want := layoutcopy.NewMemoryStore()
		if _, err := want.ReplaceAisleAccess(context.Background(), events[n-1].Aisle); err != nil {
			t.Fatal(err)
		}
		gp, gok, _ := got.AccessProfileOf(context.Background(), layoutAisle)
		wp, wok, _ := want.AccessProfileOf(context.Background(), layoutAisle)
		if gok != wok || gp.AccessClass != wp.AccessClass || len(gp.LevelAccess) != len(wp.LevelAccess) || gp.LevelAccess["06"] != wp.LevelAccess["06"] {
			t.Fatalf("copy = %+v, %v after order %v; want the newest declaration %+v, %v", gp, gok, order, wp, wok)
		}
	})
}

func must1(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
