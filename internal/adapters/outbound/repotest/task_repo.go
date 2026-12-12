package repotest

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

func newTask(id string, cpt time.Time) *task.Task {
	return task.New(shared.TaskId(id), task.Pick, shared.NewCPT(cpt), shared.OrderRef("ORD-"+id), shared.NewCapabilitySet("pick"), false, false)
}

func awaiting(id string, cpt time.Time) *task.Task {
	tk := newTask(id, cpt)
	if err := tk.MarkTransportRequested("LPN-"+id, base); err != nil {
		panic(err)
	}
	if err := tk.EnterAwaitingContainer(); err != nil {
		panic(err)
	}
	return tk
}

// RunTaskTransport runs the transport-related TaskRepo contract: the
// transport block and AwaitingContainer round-trip, and the claim and CPT
// paths treat AwaitingContainer the way the use cases rely on.
func RunTaskTransport(t *testing.T, fresh func(t *testing.T) ports.TaskRepo) {
	cases := []struct {
		name string
		run  func(t *testing.T, repo ports.TaskRepo)
	}{
		{"FullTransportBlockRoundTripsOnEveryReadPath", fullBlock},
		{"APlainTaskRehydratesToTransportNone", plainTask},
		{"AwaitingContainerRoundTripsAsItsDomainConstant", awaitingRoundTrip},
		{"FindOpenPastCPTSweepsAwaitingContainer", sweepAwaiting},
		{"AwaitingContainerIsNeverClaimable", notClaimable},
		{"CountByTypeAndStatusCountsAwaitingContainer", countAwaiting},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.run(t, fresh(t)) })
	}
}

func fullBlock(t *testing.T, repo ports.TaskRepo) {
	ctx := context.Background()
	want := task.Transport{ContainerID: "LPN-9", Attempt: 3, OrderID: "TO-77", State: task.TransportRejected, Refusal: "CONTAINER_BUSY", LegBase: 2}
	tk := newTask("full", base.Add(time.Hour)).WithTransport(want)
	must(t, repo.Save(ctx, tk))

	byID, err := repo.FindById(ctx, "full")
	must(t, err)
	byOrder, err := repo.FindByOrderRef(ctx, "ORD-full")
	must(t, err)
	if byID == nil || len(byOrder) != 1 {
		t.Fatalf("FindById = %v, FindByOrderRef = %d rows", byID, len(byOrder))
	}
	for name, got := range map[string]*task.Task{"FindById": byID, "FindByOrderRef": byOrder[0]} {
		if got.Transport() != want {
			t.Errorf("%s transport = %+v, want %+v", name, got.Transport(), want)
		}
		if got.Transport().LegAttempt() != 1 {
			t.Errorf("%s LegAttempt = %d, want 1 (LegBase must survive a restart)", name, got.Transport().LegAttempt())
		}
	}
	// Saving again overwrites the block (the upsert carries the whole state).
	next := task.Transport{ContainerID: "LPN-9", Attempt: 4, State: task.TransportRequested, LegBase: 2}
	must(t, repo.Save(ctx, byID.WithTransport(next)))
	again, _ := repo.FindById(ctx, "full")
	if again.Transport() != next {
		t.Fatalf("after a second Save transport = %+v, want %+v", again.Transport(), next)
	}
}

func plainTask(t *testing.T, repo ports.TaskRepo) {
	ctx := context.Background()
	must(t, repo.Save(ctx, newTask("plain", base.Add(time.Hour))))
	got, _ := repo.FindById(ctx, "plain")
	if got == nil || got.Transport() != (task.Transport{State: task.TransportNone}) {
		t.Fatalf("a task without transport = %+v, want TransportNone/attempt 0", got)
	}
}

func awaitingRoundTrip(t *testing.T, repo ports.TaskRepo) {
	ctx := context.Background()
	must(t, repo.Save(ctx, awaiting("aw", base.Add(time.Hour))))
	got, _ := repo.FindById(ctx, "aw")
	if got == nil || got.Status() != task.AwaitingContainer {
		t.Fatalf("status = %v, want AwaitingContainer", got)
	}
	if want := (task.Transport{ContainerID: "LPN-aw", Attempt: 1, State: task.TransportRequested}); got.Transport() != want {
		t.Fatalf("transport = %+v, want %+v", got.Transport(), want)
	}
}

func sweepAwaiting(t *testing.T, repo ports.TaskRepo) {
	ctx := context.Background()
	past, future := base.Add(-time.Hour), base.Add(time.Hour)
	claimed := newTask("claimed", past)
	must(t, claimed.Claim("S1", shared.NewCapabilitySet("pick"), base.Add(-2*time.Hour), time.Hour))
	done := task.Rehydrate("done", task.Pick, task.Completed, shared.NewCPT(past), "ORD-done", shared.NewCapabilitySet("pick"), nil, false, false, nil)
	for _, tk := range []*task.Task{
		newTask("pending", past), claimed, awaiting("awaiting", past), done,
		awaiting("awaiting-future", future), newTask("pending-future", future),
	} {
		must(t, repo.Save(ctx, tk))
	}
	got, err := repo.FindOpenPastCPT(ctx, base)
	must(t, err)
	seen := map[string]bool{}
	for _, tk := range got {
		seen[string(tk.Id())] = true
	}
	want := map[string]bool{"pending": true, "claimed": true, "awaiting": true}
	if len(seen) != len(want) {
		t.Fatalf("swept %v, want %v", seen, want)
	}
	for id := range want {
		if !seen[id] {
			t.Fatalf("swept %v, want %v (AwaitingContainer must be swept like Pending: the CPT clock runs, D3)", seen, want)
		}
	}
}

func notClaimable(t *testing.T, repo ports.TaskRepo) {
	ctx := context.Background()
	must(t, repo.Save(ctx, awaiting("aw", base.Add(time.Hour))))
	must(t, repo.Save(ctx, newTask("pend", base.Add(2*time.Hour))))
	got, err := repo.FindClaimableByType(ctx, task.Pick, base)
	must(t, err)
	if len(got) != 1 || got[0].Id() != "pend" {
		t.Fatalf("claimable = %v, want only the Pending task", got)
	}
	// A stale reader that still saw the task Pending tries to claim it.
	claim := newTask("aw", base.Add(time.Hour))
	must(t, claim.Claim("S1", shared.NewCapabilitySet("pick"), base, time.Minute))
	ok, err := repo.SaveClaim(ctx, claim, base)
	must(t, err)
	if ok {
		t.Fatal("SaveClaim must refuse an AwaitingContainer row")
	}
}

func countAwaiting(t *testing.T, repo ports.TaskRepo) {
	ctx := context.Background()
	must(t, repo.Save(ctx, awaiting("aw", base.Add(time.Hour))))
	must(t, repo.Save(ctx, newTask("pend", base.Add(time.Hour))))
	for status, want := range map[task.Status]int{task.AwaitingContainer: 1, task.Pending: 1, task.Claimed: 0} {
		if got, err := repo.CountByTypeAndStatus(ctx, task.Pick, status); err != nil || got != want {
			t.Errorf("count(%s) = %d, %v; want %d", status, got, err, want)
		}
	}
}
