package repotest

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// RunTaskEquipmentWait runs the equipment wait contract (ADR 0079): the read
// the stall sweep drives from, and the two columns that carry the episode. The
// memory double and Postgres must agree.
func RunTaskEquipmentWait(t *testing.T, fresh func(t *testing.T) ports.TaskRepo) {
	cases := []struct {
		name string
		run  func(t *testing.T, repo ports.TaskRepo)
	}{
		{"OnlyPendingTasksWithAnEquipmentNeedAndNoReportAreReturned", waitCandidatesFilter},
		{"CandidatesComeInAscendingIdOrderFromAfterWithinTheLimit", waitCandidatesKeyset},
		{"ATaskSeenWaitingButNotReportedIsStillACandidate", waitCandidatesSeen},
		{"TheEpisodeRoundTripsThroughSaveAndFindById", waitRoundTrip},
		{"AClaimEndsTheEpisodeInTheStoredRow", waitClaimClears},
		{"ANothingToReturnIsAnEmptyResultAndNoError", waitCandidatesEmpty},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.run(t, fresh(t)) })
	}
}

var waitCaps = shared.NewCapabilitySet("pick", "access:LIFT_HIGH", "hu:pallet")

func equipTask(id string, caps shared.CapabilitySet) *task.Task {
	return task.New(shared.TaskId(id), task.Pick, shared.NewCPT(base.Add(time.Hour)), shared.OrderRef("ORD-"+id), caps, false, false)
}

func saveTask(t *testing.T, repo ports.TaskRepo, tk *task.Task) {
	t.Helper()
	must(t, repo.Save(context.Background(), tk))
}

func candidateIds(t *testing.T, repo ports.TaskRepo, after string, limit int) []string {
	t.Helper()
	got, err := repo.FindEquipmentWaitCandidates(context.Background(), shared.TaskId(after), limit)
	must(t, err)
	ids := make([]string, 0, len(got))
	for _, tk := range got {
		ids = append(ids, string(tk.Id()))
	}
	return ids
}

func waitCandidatesFilter(t *testing.T, repo ports.TaskRepo) {
	saveTask(t, repo, equipTask("a-wait", waitCaps))
	saveTask(t, repo, equipTask("b-needs-nothing", shared.NewCapabilitySet("pick")))
	saveTask(t, repo, equipTask("c-bare-prefix", shared.NewCapabilitySet("pick", "access:", "hu:", "equip:")))
	saveTask(t, repo, equipTask("d-case", shared.NewCapabilitySet("pick", "ACCESS:LIFT_HIGH")))
	claimed := equipTask("e-claimed", waitCaps)
	must(t, claimed.Claim("S-1", waitCaps, base, time.Hour))
	saveTask(t, repo, claimed)
	done := equipTask("f-done", waitCaps)
	must(t, done.Claim("S-1", waitCaps, base, time.Hour))
	must(t, done.Complete("S-1", base))
	saveTask(t, repo, done)
	reported := equipTask("g-reported", waitCaps)
	must(t, reported.NoteEquipmentWait(base))
	must(t, reported.ReportEquipmentWait(base.Add(time.Minute)))
	saveTask(t, repo, reported)
	saveTask(t, repo, awaitingEquip("h-awaiting"))
	wantIds(t, candidateIds(t, repo, "", 100), "a-wait")
}

func awaitingEquip(id string) *task.Task {
	tk := equipTask(id, waitCaps)
	must0(tk.MarkTransportRequested("LPN-"+id, base))
	must0(tk.EnterAwaitingContainer())
	return tk
}

func must0(err error) {
	if err != nil {
		panic(err)
	}
}

func waitCandidatesKeyset(t *testing.T, repo ports.TaskRepo) {
	for _, id := range []string{"t-30", "t-10", "t-50", "t-20", "t-40"} { // saved out of order on purpose
		saveTask(t, repo, equipTask(id, waitCaps))
	}
	wantIds(t, candidateIds(t, repo, "", 2), "t-10", "t-20")
	wantIds(t, candidateIds(t, repo, "t-20", 2), "t-30", "t-40")
	wantIds(t, candidateIds(t, repo, "t-40", 2), "t-50")
	wantIds(t, candidateIds(t, repo, "t-50", 2))
	wantIds(t, candidateIds(t, repo, "", 100), "t-10", "t-20", "t-30", "t-40", "t-50")
}

func waitCandidatesSeen(t *testing.T, repo ports.TaskRepo) {
	tk := equipTask("seen", waitCaps)
	must(t, tk.NoteEquipmentWait(base))
	saveTask(t, repo, tk)
	wantIds(t, candidateIds(t, repo, "", 10), "seen")
}

func waitCandidatesEmpty(t *testing.T, repo ports.TaskRepo) {
	wantIds(t, candidateIds(t, repo, "", 10))
}

func waitRoundTrip(t *testing.T, repo ports.TaskRepo) {
	ctx := context.Background()
	tk := equipTask("rt", waitCaps)
	must(t, tk.NoteEquipmentWait(base))
	saveTask(t, repo, tk)
	got, err := repo.FindById(ctx, "rt")
	must(t, err)
	if s := got.EquipmentWaitSince(); s == nil || !s.Equal(base) || got.EquipmentWaitReportedAt() != nil {
		t.Fatalf("after a sighting: since=%v reported=%v", got.EquipmentWaitSince(), got.EquipmentWaitReportedAt())
	}
	must(t, got.ReportEquipmentWait(base.Add(time.Minute)))
	saveTask(t, repo, got)
	again, err := repo.FindById(ctx, "rt")
	must(t, err)
	if r := again.EquipmentWaitReportedAt(); r == nil || !r.Equal(base.Add(time.Minute)) || again.EquipmentWaitSince() == nil {
		t.Fatalf("after the report: since=%v reported=%v", again.EquipmentWaitSince(), again.EquipmentWaitReportedAt())
	}
	again.ClearEquipmentWaitSince() // a report is never erased by a clear
	saveTask(t, repo, again)
	kept, err := repo.FindById(ctx, "rt")
	must(t, err)
	if kept.EquipmentWaitReportedAt() == nil {
		t.Fatal("the report must survive a save")
	}
	plain, err := repo.FindById(ctx, "no-such")
	must(t, err)
	if plain != nil {
		t.Fatal("unknown id must be nil")
	}
}

func waitClaimClears(t *testing.T, repo ports.TaskRepo) {
	ctx := context.Background()
	tk := equipTask("cl", waitCaps)
	must(t, tk.NoteEquipmentWait(base))
	must(t, tk.ReportEquipmentWait(base.Add(time.Minute)))
	saveTask(t, repo, tk)
	mine, err := repo.FindById(ctx, "cl")
	must(t, err)
	must(t, mine.Claim("S-1", waitCaps, base.Add(2*time.Minute), time.Hour))
	ok, err := repo.SaveClaim(ctx, mine, base.Add(2*time.Minute))
	must(t, err)
	if !ok {
		t.Fatal("the claim must win")
	}
	got, err := repo.FindById(ctx, "cl")
	must(t, err)
	if got.EquipmentWaitSince() != nil || got.EquipmentWaitReportedAt() != nil {
		t.Fatalf("a claim must clear the episode in the stored row: since=%v reported=%v", got.EquipmentWaitSince(), got.EquipmentWaitReportedAt())
	}
	wantIds(t, candidateIds(t, repo, "", 10))
}
