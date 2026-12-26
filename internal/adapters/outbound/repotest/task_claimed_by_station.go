package repotest

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// RunTaskClaimedByStation runs the FindClaimedByStation contract (ADR 0076): the
// read behind the lease release. It returns the tasks a station holds a lease
// on, in ascending id order, whether or not the lease has expired (the release
// re-checks under the row lock); nothing else.
func RunTaskClaimedByStation(t *testing.T, fresh func(t *testing.T) ports.TaskRepo) {
	cases := []struct {
		name string
		run  func(t *testing.T, repo ports.TaskRepo)
	}{
		{"ReturnsOnlyTheTasksTheStationHoldsInAscendingIdOrder", claimedOnlyOwnAscending},
		{"APendingCompletedOrOtherStationsTaskIsNotReturned", claimedExcludesOthers},
		{"AnExpiredLeaseIsStillReturnedSoTheCallerDecides", claimedKeepsExpired},
		{"AReleasedTaskIsNoLongerReturned", claimedDropsReleased},
		{"AStationWithNothingGetsAnEmptyResultAndNoError", claimedEmpty},
		{"TheLeaseSurvivesTheRound", claimedLeaseRoundTrip},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.run(t, fresh(t)) })
	}
}

func claimedBy(t *testing.T, repo ports.TaskRepo, id, station string, lease time.Duration) *task.Task {
	t.Helper()
	tk := newTask(id, base.Add(time.Hour))
	must(t, tk.Claim(shared.StationId(station), shared.NewCapabilitySet("pick"), base, lease))
	must(t, repo.Save(context.Background(), tk))
	return tk
}

func claimedIds(t *testing.T, repo ports.TaskRepo, station string) []string {
	t.Helper()
	got, err := repo.FindClaimedByStation(context.Background(), shared.StationId(station))
	must(t, err)
	ids := make([]string, 0, len(got))
	for _, tk := range got {
		ids = append(ids, string(tk.Id()))
	}
	return ids
}

func wantIds(t *testing.T, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("ids = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("ids = %v, want %v", got, want)
		}
	}
}

func claimedOnlyOwnAscending(t *testing.T, repo ports.TaskRepo) {
	for _, id := range []string{"t-30", "t-10", "t-20"} { // saved out of order on purpose
		claimedBy(t, repo, id, "S-1", time.Hour)
	}
	wantIds(t, claimedIds(t, repo, "S-1"), "t-10", "t-20", "t-30")
}

func claimedExcludesOthers(t *testing.T, repo ports.TaskRepo) {
	ctx := context.Background()
	claimedBy(t, repo, "mine", "S-1", time.Hour)
	claimedBy(t, repo, "theirs", "S-2", time.Hour)
	must(t, repo.Save(ctx, newTask("pending", base.Add(time.Hour))))
	done := newTask("done", base.Add(time.Hour))
	must(t, done.Claim("S-1", shared.NewCapabilitySet("pick"), base, time.Hour))
	must(t, done.Complete("S-1", base.Add(time.Minute)))
	must(t, repo.Save(ctx, done))
	wantIds(t, claimedIds(t, repo, "S-1"), "mine")
	wantIds(t, claimedIds(t, repo, "S-2"), "theirs")
}

func claimedKeepsExpired(t *testing.T, repo ports.TaskRepo) {
	claimedBy(t, repo, "expired", "S-1", time.Nanosecond) // long gone by any wall clock
	wantIds(t, claimedIds(t, repo, "S-1"), "expired")
}

func claimedDropsReleased(t *testing.T, repo ports.TaskRepo) {
	tk := claimedBy(t, repo, "t-1", "S-1", time.Hour)
	must(t, tk.ReleaseLease("S-1", base.Add(time.Minute)))
	must(t, repo.Save(context.Background(), tk))
	wantIds(t, claimedIds(t, repo, "S-1"))
}

func claimedEmpty(t *testing.T, repo ports.TaskRepo) {
	wantIds(t, claimedIds(t, repo, "nobody"))
}

func claimedLeaseRoundTrip(t *testing.T, repo ports.TaskRepo) {
	want := claimedBy(t, repo, "t-1", "S-1", 7*time.Minute)
	got, err := repo.FindClaimedByStation(context.Background(), "S-1")
	must(t, err)
	if len(got) != 1 || got[0].Status() != task.Claimed || got[0].Lease() == nil ||
		got[0].Lease().StationId != "S-1" || !got[0].Lease().Expiry.Equal(want.Lease().Expiry) {
		t.Fatalf("got %+v, want a claimed task with the stored lease %+v", got, want.Lease())
	}
}
