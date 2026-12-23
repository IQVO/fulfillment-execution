package memory_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

func TestEquipmentGrants_MatchesStationOccupantAndInstant(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)
	g := memory.NewEquipmentGrants()
	ctx := context.Background()

	if got, err := g.GrantsFor(ctx, "s1", "a", t0); err != nil || len(got) != 0 {
		t.Fatalf("no session: got %v, %v; want empty, nil", got, err)
	}

	g.SignOn("s1", "a", t0, "access:LIFT_HIGH", "hu:pallet")
	g.SignOn("s1", "a", t0, "equip:reach-truck")
	cases := []struct {
		name     string
		station  string
		occupant string
		at       time.Time
		want     int
	}{
		{"holder", "s1", "a", t0, 3},
		{"before sign-on", "s1", "a", t0.Add(-time.Second), 0},
		{"other occupant, same station", "s1", "b", t0, 0},
		{"same occupant, other station", "s2", "a", t0, 0},
	}
	for _, tc := range cases {
		got, err := g.GrantsFor(ctx, shared.StationId(tc.station), station.OccupantId(tc.occupant), tc.at)
		if err != nil || len(got) != tc.want {
			t.Fatalf("%s: got %v, %v; want %d grants", tc.name, got, err, tc.want)
		}
	}

	g.SignOff("s1", "a", t0.Add(time.Hour))
	if got, _ := g.GrantsFor(ctx, "s1", "a", t0.Add(time.Hour-time.Nanosecond)); len(got) != 3 {
		t.Fatalf("just before sign-off: got %v, want 3", got)
	}
	if got, _ := g.GrantsFor(ctx, "s1", "a", t0.Add(time.Hour)); len(got) != 0 {
		t.Fatalf("at sign-off: got %v, want none (until is exclusive)", got)
	}
}

func TestEquipmentGrants_FailureAndCallCount(t *testing.T) {
	g := memory.NewEquipmentGrants()
	boom := errors.New("boom")
	g.FailWith(boom)
	if _, err := g.GrantsFor(context.Background(), "s1", "a", time.Now()); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	g.FailWith(nil)
	if _, err := g.GrantsFor(context.Background(), "s1", "a", time.Now()); err != nil {
		t.Fatalf("err = %v after restoring", err)
	}
	if g.Calls() != 2 {
		t.Fatalf("calls = %d, want 2 (failed reads count)", g.Calls())
	}
}
