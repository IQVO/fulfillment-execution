package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// Work is claimed only at a checked-in station (ADR 0071): with
// RequireCheckIn on, ClaimNext refuses a station nobody occupies and leaves
// the pool untouched; with it off (the code default) an empty station
// still claims, exactly as before the rule existed.
func TestClaimNext_RequiresACheckedInStation(t *testing.T) {
	cases := []struct {
		name      string
		require   bool
		register  bool
		occupant  string
		wantErr   error
		wantClaim bool
	}{
		{name: "no station", require: true, register: false, wantErr: usecases.ErrStationNotFound},
		{name: "station nobody checked in at", require: true, register: true, wantErr: usecases.ErrStationNotCheckedIn},
		{name: "checked-in station", require: true, register: true, occupant: "worker-1", wantClaim: true},
		{name: "rule off: empty station still claims", require: false, register: true, wantClaim: true},
		{name: "rule off: checked-in station claims", require: false, register: true, occupant: "worker-1", wantClaim: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness()
			ctx := context.Background()
			created := seedClaimPick(t, h)
			if tc.register {
				seedStation(t, h, tc.occupant)
			}
			published := len(h.publisher.Events())

			claim := &usecases.ClaimNext{Tasks: h.tasks, Stations: h.stations, Publisher: h.publisher, Clock: h.clock, RequireCheckIn: tc.require}
			got, err := claim.Execute(ctx, "s1", task.Pick)

			if !tc.wantClaim {
				assertRefusedClaim(t, h, created.Id(), published, err, tc.wantErr)
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.Id() != created.Id() || got.Status() != task.Claimed {
				t.Fatalf("claimed %s (%s), want %s Claimed", got.Id(), got.Status(), created.Id())
			}
		})
	}
}

func seedClaimPick(t *testing.T, h *harness) *task.Task {
	t.Helper()
	create := &usecases.CreateTask{Tasks: h.tasks, Publisher: h.publisher, Clock: h.clock, NewId: idSeq("t")}
	created, err := create.Execute(context.Background(), task.Pick, shared.NewCPT(epoch.Add(time.Hour)), "order-1", shared.NewCapabilitySet("pick"), false, false)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	return created
}

// seedStation registers s1 (caps "pick"), checked in by occupant unless
// occupant is empty.
func seedStation(t *testing.T, h *harness, occupant string) {
	t.Helper()
	st := station.New("s1", shared.NewCapabilitySet("pick"))
	if occupant != "" {
		if err := st.CheckIn(station.OccupantId(occupant)); err != nil {
			t.Fatalf("check in: %v", err)
		}
	}
	_ = h.stations.Save(context.Background(), st)
}

// assertRefusedClaim checks a refused claim left the task Pending and
// published nothing.
func assertRefusedClaim(t *testing.T, h *harness, id shared.TaskId, published int, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
	stored, _ := h.tasks.FindById(context.Background(), id)
	if stored.Status() != task.Pending {
		t.Fatalf("task status = %s after a refused claim, want Pending", stored.Status())
	}
	if n := len(h.publisher.Events()); n != published {
		t.Fatalf("a refused claim published %d event(s)", n-published)
	}
}

// The refusal is checked before the pool is read: an empty station is told
// it is not checked in even when there is nothing to claim, so the floor
// fixes the check-in first instead of waiting on an empty queue.
func TestClaimNext_NotCheckedInWinsOverAnEmptyPool(t *testing.T) {
	h := newHarness()
	ctx := context.Background()
	_ = h.stations.Save(ctx, station.New("s1", shared.NewCapabilitySet("pick")))
	claim := &usecases.ClaimNext{Tasks: h.tasks, Stations: h.stations, Publisher: h.publisher, Clock: h.clock, RequireCheckIn: true}
	if _, err := claim.Execute(ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrStationNotCheckedIn) {
		t.Fatalf("err = %v, want ErrStationNotCheckedIn", err)
	}
}

// A checked-out station is empty again: the rule reads the station's
// occupancy at claim time, not whether it was ever checked in.
func TestClaimNext_CheckedOutStationCannotClaim(t *testing.T) {
	h := newHarness()
	ctx := context.Background()
	create := &usecases.CreateTask{Tasks: h.tasks, Publisher: h.publisher, Clock: h.clock, NewId: idSeq("t")}
	_, _ = create.Execute(ctx, task.Pick, shared.NewCPT(epoch.Add(time.Hour)), "order-1", shared.NewCapabilitySet("pick"), false, false)
	_ = h.stations.Save(ctx, station.New("s1", shared.NewCapabilitySet("pick")))
	if _, err := (&usecases.CheckInStation{Stations: h.stations}).Execute(ctx, "s1", "worker-1"); err != nil {
		t.Fatalf("check in: %v", err)
	}
	if _, err := (&usecases.CheckOutStation{Stations: h.stations}).Execute(ctx, "s1"); err != nil {
		t.Fatalf("check out: %v", err)
	}
	claim := &usecases.ClaimNext{Tasks: h.tasks, Stations: h.stations, Publisher: h.publisher, Clock: h.clock, RequireCheckIn: true}
	if _, err := claim.Execute(ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrStationNotCheckedIn) {
		t.Fatalf("err = %v, want ErrStationNotCheckedIn", err)
	}
}

// FormWorkBatch claims through the same claimer, so the same rule holds for
// a pick walk: no anchor is claimed and no batch forms at an empty station.
func TestFormWorkBatch_RequiresACheckedInStation(t *testing.T) {
	now := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	fx := newBatchFixture(t, now, []pickSeed{{id: "a", cpt: now.Add(time.Hour), sku: "SKU-1", fromBin: "A-01", caps: []string{"pick"}}})
	fx.form.RequireCheckIn = true
	if _, err := fx.form.Execute(fx.ctx, "s-1"); !errors.Is(err, usecases.ErrStationNotCheckedIn) {
		t.Fatalf("err = %v, want ErrStationNotCheckedIn", err)
	}
	stored, _ := fx.tasks.FindById(fx.ctx, "a")
	if stored.Status() != task.Pending {
		t.Fatalf("anchor status = %s after a refused walk, want Pending", stored.Status())
	}

	st, _ := fx.stations.FindById(fx.ctx, "s-1")
	if err := st.CheckIn("worker-1"); err != nil {
		t.Fatalf("check in: %v", err)
	}
	_ = fx.stations.Save(fx.ctx, st)
	out, err := fx.form.Execute(fx.ctx, "s-1")
	if err != nil {
		t.Fatalf("checked-in station: %v", err)
	}
	if out.AnchorTaskId != "a" {
		t.Fatalf("anchor = %s, want a", out.AnchorTaskId)
	}
}

// poolMustNotBeRead fails the test if the claim reads the pool.
type poolMustNotBeRead struct {
	ports.TaskRepo
	t *testing.T
}

func (r poolMustNotBeRead) FindClaimableByType(context.Context, task.Type, time.Time) ([]*task.Task, error) {
	r.t.Fatal("the pool was read before the check-in refusal")
	return nil, nil
}

// The check-in refusal comes before the pool is read (ADR 0071): an empty
// station never costs a claimable-task query.
func TestClaimNext_CheckInRefusalDoesNotReadThePool(t *testing.T) {
	h := newHarness()
	ctx := context.Background()
	_ = h.stations.Save(ctx, station.New("s1", shared.NewCapabilitySet("pick")))
	claim := &usecases.ClaimNext{Tasks: poolMustNotBeRead{TaskRepo: h.tasks, t: t}, Stations: h.stations, Publisher: h.publisher, Clock: h.clock, RequireCheckIn: true}
	if _, err := claim.Execute(ctx, "s1", task.Pick); !errors.Is(err, usecases.ErrStationNotCheckedIn) {
		t.Fatalf("err = %v, want ErrStationNotCheckedIn", err)
	}
}
