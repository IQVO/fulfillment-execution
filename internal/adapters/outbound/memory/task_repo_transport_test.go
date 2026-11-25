package memory_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

var transportCPT = shared.NewCPT(time.Date(2026, 11, 25, 18, 0, 0, 0, time.UTC))

func awaitingTask(id string) *task.Task {
	tk := task.New(shared.TaskId(id), task.Pick, transportCPT, shared.OrderRef("ORD-1-line-1"), shared.NewCapabilitySet("pick"), false, false)
	at := transportCPT.Time().Add(-time.Hour)
	if err := tk.MarkTransportRequested("LPN-1", at); err != nil {
		panic(err)
	}
	if err := tk.EnterAwaitingContainer(); err != nil {
		panic(err)
	}
	return tk
}

// The in-memory repo stands in for Postgres, which rehydrates a fresh
// aggregate on every read (migration 0029 columns): the transport
// correlation and AwaitingContainer must round-trip through Save/FindById.
func TestTaskRepo_TransportAndAwaitingContainerRoundTrip(t *testing.T) {
	ctx := context.Background()
	repo := memory.NewTaskRepo()
	if err := repo.Save(ctx, awaitingTask("t-1")); err != nil {
		t.Fatal(err)
	}
	got, err := repo.FindById(ctx, "t-1")
	if err != nil || got == nil {
		t.Fatalf("FindById = %v, %v", got, err)
	}
	if got.Status() != task.AwaitingContainer {
		t.Fatalf("status = %s, want AwaitingContainer", got.Status())
	}
	want := task.Transport{ContainerID: "LPN-1", Attempt: 1, State: task.TransportRequested}
	if got.Transport() != want {
		t.Fatalf("transport = %+v, want %+v", got.Transport(), want)
	}
}

// An AwaitingContainer task is never claimable through the double either:
// claim-next skips it and the compare-and-set refuses it, exactly like the
// Postgres row it stands in for.
func TestTaskRepo_AwaitingContainerIsNotClaimable(t *testing.T) {
	ctx := context.Background()
	repo := memory.NewTaskRepo()
	if err := repo.Save(ctx, awaitingTask("t-1")); err != nil {
		t.Fatal(err)
	}
	now := transportCPT.Time().Add(-time.Hour)
	claimable, err := repo.FindClaimableByType(ctx, task.Pick, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimable) != 0 {
		t.Fatalf("FindClaimableByType = %v, want empty while awaiting the container", ids(claimable))
	}
	tk, _ := repo.FindById(ctx, "t-1")
	if err := tk.Claim("stn-1", shared.NewCapabilitySet("pick"), now, 5*time.Minute); err == nil {
		t.Fatal("the domain must refuse a direct claim on an AwaitingContainer task")
	}
	if ok, err := repo.SaveClaim(ctx, tk, now); err != nil || ok {
		t.Fatalf("SaveClaim on a non-claimable snapshot = %v, %v, want false, nil", ok, err)
	}
}
