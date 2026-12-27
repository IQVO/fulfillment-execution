package usecases_test

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// First sighting stamps, nothing is published; a pass within the grace changes
// nothing.
func TestSweepEquipmentWaits_TheFirstSightingOnlyStampsAndTheGraceHoldsTheReport(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pending("t-1", ewNeeds...)

	if n := f.sweep(t); n != 0 {
		t.Fatalf("first pass reported %d, want 0 (it only notes the wait)", n)
	}
	if s := f.task(t, "t-1").EquipmentWaitSince(); s == nil || !s.Equal(epoch) {
		t.Fatalf("since = %v, want the first sighting %v", s, epoch)
	}
	f.wantNames(t)

	f.at(ewGrace - time.Nanosecond)
	if n := f.sweep(t); n != 0 {
		t.Fatalf("one instant before the grace reported %d, want 0", n)
	}
	f.wantNames(t)
}

// The report comes once the grace has run from the first sighting, exactly once,
// carrying the missing needs, the site and the CPT.
func TestSweepEquipmentWaits_ReportsOnceAfterTheGraceFromTheFirstSighting(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pending("t-1", ewNeeds...)
	f.sweep(t)

	f.at(ewGrace)
	if n := f.sweep(t); n != 1 {
		t.Fatalf("at the grace reported %d, want 1", n)
	}
	w := f.waiting()
	if len(w) != 1 {
		t.Fatalf("published %d TaskWaitingForEquipment, want 1", len(w))
	}
	if w[0].TaskId != "t-1" || w[0].TaskType != "PICK" || w[0].SiteId != "WH1" ||
		!slices.Equal(w[0].Missing, []string{"access:LIFT_HIGH", "hu:pallet"}) ||
		w[0].CPT == nil || !w[0].CPT.Equal(epoch.Add(time.Hour)) || !w[0].OccurredAt().Equal(epoch.Add(ewGrace)) {
		t.Fatalf("event = %+v", w[0])
	}
	if r := f.task(t, "t-1").EquipmentWaitReportedAt(); r == nil || !r.Equal(epoch.Add(ewGrace)) {
		t.Fatalf("reported_at = %v", r)
	}
	if !slices.Equal(f.obs.reported, []string{"PICK"}) || len(f.obs.would) != 0 {
		t.Fatalf("observer = %+v", f.obs)
	}
}

// A redelivered or repeated pass finds the episode already reported.
func TestSweepEquipmentWaits_ARepeatedPassPublishesNothingMore(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pending("t-1", ewNeeds...)
	f.sweep(t)
	f.at(ewGrace)
	f.sweep(t)
	for _, d := range []time.Duration{ewGrace, 2 * ewGrace, 24 * time.Hour} {
		f.at(d)
		if n := f.sweep(t); n != 0 {
			t.Fatalf("pass at +%v reported %d, want 0", d, n)
		}
	}
	if got := len(f.waiting()); got != 1 {
		t.Fatalf("published %d facts, want exactly 1", got)
	}
}

// missing = the task's equipment needs minus the union of the site's grants.
func TestSweepEquipmentWaits_MissingIsTheNeedsMinusTheUnionOfTheSite(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pending("t-1", ewNeeds...)
	f.signOn("s1", "u1", "WH1", shared.NewCapabilitySet("access:LIFT_HIGH"))
	f.sweep(t)
	f.at(ewGrace)
	if n := f.sweep(t); n != 1 {
		t.Fatalf("reported %d, want 1", n)
	}
	if got := f.waiting()[0].Missing; !slices.Equal(got, []string{"hu:pallet"}) {
		t.Fatalf("missing = %v, want only hu:pallet", got)
	}
}

// Two units, two stations: each need is covered by SOME session at the site, so
// the sweep reports nothing (the stated limit of the union).
func TestSweepEquipmentWaits_TheUnionCoversNeedsHeldByDifferentUnits(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pending("t-1", ewNeeds...)
	f.signOn("s1", "u1", "WH1", shared.NewCapabilitySet("access:LIFT_HIGH"))
	f.signOn("s2", "u2", "WH1", shared.NewCapabilitySet("hu:pallet"))
	f.sweep(t)
	f.at(2 * ewGrace)
	if n := f.sweep(t); n != 0 || len(f.waiting()) != 0 {
		t.Fatalf("a union-covered task must not be reported: n=%d events=%d", n, len(f.waiting()))
	}
	if f.task(t, "t-1").EquipmentWaitSince() != nil {
		t.Fatal("a covered task carries no sighting")
	}
}

func TestSweepEquipmentWaits_OnlyTheTasksSiteCounts(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pending("t-1", ewNeeds...)
	f.signOn("s1", "u1", "WH2", ewLiftAll) // another site
	f.sweep(t)
	f.at(ewGrace)
	if n := f.sweep(t); n != 1 {
		t.Fatalf("another site's truck must not cover the task: reported %d", n)
	}
}

func TestSweepEquipmentWaits_AnEndedSessionOrAnUnusableUnitCoversNothing(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pending("t-1", ewNeeds...)
	f.pending("t-2", ewNeeds...)
	f.signOn("s1", "u1", "WH1", ewLiftAll)
	f.sweep(t) // covered: nothing stamped
	f.at(time.Minute)
	f.signOff("s1", "u1")
	f.sweep(t) // seen uncovered now
	f.at(time.Minute + ewGrace)
	if n := f.sweep(t); n != 2 {
		t.Fatalf("after the sign-off reported %d, want both tasks", n)
	}

	g := newEWFixture(usecases.EquipmentOn)
	g.pending("t-1", ewNeeds...)
	g.signOn("s1", "u1", "WH1", ewLiftAll)
	g.unitStatus("u1", "WH1", "OUT_OF_SERVICE")
	g.sweep(t)
	g.at(ewGrace)
	if n := g.sweep(t); n != 1 {
		t.Fatalf("an out-of-service unit covers nothing: reported %d", n)
	}
}

// A task found covered again before the grace has run out restarts the clock.
func TestSweepEquipmentWaits_AFlapRestartsTheGrace(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pending("t-1", ewNeeds...)
	f.sweep(t) // seen at +0
	f.at(2 * time.Minute)
	f.signOn("s1", "u1", "WH1", ewLiftAll)
	f.sweep(t) // covered at +2m: the sighting is forgotten
	if f.task(t, "t-1").EquipmentWaitSince() != nil {
		t.Fatal("a covered task must have its sighting cleared")
	}
	f.at(3 * time.Minute)
	f.signOff("s1", "u1")
	f.sweep(t)    // seen again at +3m
	f.at(ewGrace) // +5m: 5m after the FIRST sighting, only 2m after the second
	if n := f.sweep(t); n != 0 {
		t.Fatalf("reported %d at +5m, want 0: the grace restarted at +3m", n)
	}
	f.at(3*time.Minute + ewGrace)
	if n := f.sweep(t); n != 1 {
		t.Fatalf("reported %d at +8m, want 1", n)
	}
}

// Whoever commits first wins: the task was claimed between the unlocked read and
// the lock; the locked re-read finds it Claimed and nothing is reported.
func TestSweepEquipmentWaits_AClaimedTaskIsNotReported(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pending("t-1", ewNeeds...)
	f.sweep(t)
	snapshot, _ := f.tasks.FindEquipmentWaitCandidates(f.ctx, "", 10)
	mine := f.task(t, "t-1")
	if err := mine.Claim("S-9", shared.NewCapabilitySet("pick", "access:LIFT_HIGH", "hu:pallet"), epoch.Add(ewGrace), time.Hour); err != nil {
		t.Fatal(err)
	}
	if ok, err := f.tasks.SaveClaim(f.ctx, mine, epoch.Add(ewGrace)); err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	f.uc.Tasks = ewStale{TaskRepo: f.tasks, snapshot: snapshot}
	f.at(ewGrace)
	if n := f.sweep(t); n != 0 || len(f.waiting()) != 0 {
		t.Fatalf("a claimed task was reported: n=%d events=%d", n, len(f.waiting()))
	}
	if got := f.task(t, "t-1"); got.Status() != task.Claimed || got.EquipmentWaitReportedAt() != nil {
		t.Fatalf("status %s reported %v", got.Status(), got.EquipmentWaitReportedAt())
	}
}

// A need met between the unlocked read and the save: the locked re-check reads
// the site again, finds it covered, reports nothing and forgets the sighting.
func TestSweepEquipmentWaits_ANeedMetBetweenReadAndSaveIsNotReported(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pending("t-1", ewNeeds...)
	f.sweep(t)
	f.signOn("s1", "u1", "WH1", ewLiftAll)
	f.uc.Sites = &ewFlipSites{EquipmentSiteGrants: f.store, uncoveredReads: 1} // the unlocked read still sees it uncovered
	f.at(ewGrace)
	if n := f.sweep(t); n != 0 || len(f.waiting()) != 0 {
		t.Fatalf("a task whose need was met was reported: n=%d events=%d", n, len(f.waiting()))
	}
	if f.task(t, "t-1").EquipmentWaitSince() != nil {
		t.Fatal("the sighting must be forgotten when the locked re-check finds the task covered")
	}
}

// A new episode (claim, release) can be reported again; the old one cannot.
func TestSweepEquipmentWaits_AReleaseStartsANewEpisode(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pending("t-1", ewNeeds...)
	f.sweep(t)
	f.at(ewGrace)
	f.sweep(t) // reported
	mine := f.task(t, "t-1")
	if err := mine.Claim("S-9", shared.NewCapabilitySet("pick", "access:LIFT_HIGH", "hu:pallet"), f.clock.Now(), time.Hour); err != nil {
		t.Fatal(err)
	}
	_, _ = f.tasks.SaveClaim(f.ctx, mine, f.clock.Now())
	released := f.task(t, "t-1")
	if err := released.ReleaseLease("S-9", f.clock.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	_ = f.tasks.Save(f.ctx, released)
	f.at(ewGrace + 2*time.Minute)
	f.sweep(t) // new sighting
	f.at(2*ewGrace + 2*time.Minute)
	if n := f.sweep(t); n != 1 || len(f.waiting()) != 2 {
		t.Fatalf("the new episode must be reported once: n=%d total events=%d", n, len(f.waiting()))
	}
}

// What is never a candidate.
func TestSweepEquipmentWaits_IgnoresWhatIsNotWaitingForEquipment(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn, "WH1")
	f.pending("needs-nothing")                   // path capabilities only
	f.pendingAt("other-site", "WH9", ewNeeds...) // outside the allow-list
	f.pending("claimed", ewNeeds...)             // not Pending
	c := f.task(t, "claimed")
	_ = c.Claim("S-1", shared.NewCapabilitySet("pick", "access:LIFT_HIGH", "hu:pallet"), epoch, time.Hour)
	_ = f.tasks.Save(f.ctx, c)
	noSite := task.New("no-site", task.Pick, shared.NewCPT(epoch.Add(time.Hour)), "o", shared.NewCapabilitySet("pick", "access:LIFT_HIGH"), false, false)
	_ = f.tasks.Save(f.ctx, noSite) // POST /tasks work: no determinable site
	f.sweep(t)
	f.at(2 * ewGrace)
	if n := f.sweep(t); n != 0 || len(f.waiting()) != 0 {
		t.Fatalf("n=%d events=%d, want nothing", n, len(f.waiting()))
	}
	for _, id := range []string{"needs-nothing", "other-site", "claimed", "no-site"} {
		if tk := f.task(t, id); tk.EquipmentWaitSince() != nil {
			t.Fatalf("%s must not be stamped", id)
		}
	}
}

func TestSweepEquipmentWaits_OffReadsNothingAndAnswersZero(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOff)
	f.uc.Tasks = ewPanicTasks{TaskRepo: f.tasks}
	f.uc.Sites = ewPanicSites{}
	f.pending("t-1", ewNeeds...)
	if n := f.sweep(t); n != 0 {
		t.Fatalf("off reported %d", n)
	}
	var zero usecases.SweepEquipmentWaits
	if n, err := zero.Execute(context.Background()); n != 0 || err != nil {
		t.Fatalf("the zero value must be off: %d %v", n, err)
	}
}

// Shadow counts what on would consider stalled and changes nothing.
func TestSweepEquipmentWaits_ShadowOnlyCounts(t *testing.T) {
	f := newEWFixture(usecases.EquipmentShadow)
	f.pending("t-1", ewNeeds...)
	f.pending("t-evil\nforged line", ewNeeds...)
	f.pending("t-covered")
	n := f.sweep(t)
	if n != 0 {
		t.Fatalf("shadow reported %d, want 0", n)
	}
	if got := len(f.obs.would); got != 2 || len(f.obs.reported) != 0 {
		t.Fatalf("observer = %+v, want two would-report counts", f.obs)
	}
	f.at(10 * ewGrace)
	f.sweep(t)
	if got := len(f.obs.would); got != 4 {
		t.Fatalf("each pass counts what is uncovered now: would = %d, want 4", got)
	}
	f.wantNames(t)
	for _, id := range []string{"t-1", "t-evil\nforged line"} {
		if tk := f.task(t, id); tk.EquipmentWaitSince() != nil || tk.EquipmentWaitReportedAt() != nil {
			t.Fatalf("shadow must not stamp %q", id)
		}
	}
	for _, r := range f.log.records() {
		r.Attrs(func(a slog.Attr) bool {
			if v := a.Value.String(); strings.ContainsAny(v, "\r\n") {
				t.Errorf("an external value reached the log with a line break: %s=%q", a.Key, v)
			}
			return true
		})
	}
	if !f.log.has(slog.LevelDebug, "shadow") {
		t.Fatal("shadow logs what it would report at DEBUG")
	}
}

// A failed coverage read under on is an error (a false stall is worse than a
// late one); under shadow it is a WARN and the pass answers zero.
func TestSweepEquipmentWaits_AFailedCoverageReadFailsOnAndIsLoggedInShadow(t *testing.T) {
	on := newEWFixture(usecases.EquipmentOn)
	on.uc.Sites = ewFailSites{}
	on.pending("t-1", ewNeeds...)
	if _, err := on.uc.Execute(on.ctx); err == nil {
		t.Fatal("on must fail the pass when coverage cannot be read")
	}
	if len(on.waiting()) != 0 || on.task(t, "t-1").EquipmentWaitSince() != nil {
		t.Fatal("a failed read must not stamp or report")
	}
	sh := newEWFixture(usecases.EquipmentShadow)
	sh.uc.Sites = ewFailSites{}
	sh.pending("t-1", ewNeeds...)
	if n, err := sh.uc.Execute(sh.ctx); n != 0 || err != nil {
		t.Fatalf("shadow: %d %v, want 0 and no error", n, err)
	}
	if !sh.log.has(slog.LevelWarn, "shadow") {
		t.Fatal("shadow must log the failure at WARN")
	}
}

func TestSweepEquipmentWaits_APublishFailureIsReturned(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pending("t-1", ewNeeds...)
	f.sweep(t)
	f.uc.Publisher = failPublisher{}
	f.at(ewGrace)
	if _, err := f.uc.Execute(f.ctx); err == nil {
		t.Fatal("a failed publish must fail the pass (the unit of work rolls the save back)")
	}
}

// One lock at a time, in ascending id, each in its own unit of work; the number
// of tasks written in one pass is bounded and the rest wait for the next pass.
func TestSweepEquipmentWaits_LocksOneTaskAtATimeAscendingAndBoundsTheBatch(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	log := &ewLocks{}
	f.uc.Tasks = ewLoggedTasks{TaskRepo: f.tasks, log: log}
	f.uc.UnitOfWork = ewScopes{log: log}
	f.uc.Batch = 2
	for _, id := range []string{"t-3", "t-1", "t-5", "t-2", "t-4"} { // saved out of order on purpose
		f.pending(id, ewNeeds...)
	}
	f.sweep(t)
	want := []string{"begin", "lock t-1", "end", "begin", "lock t-2", "end"}
	if !slices.Equal(log.steps, want) {
		t.Fatalf("first pass steps = %v, want %v (two writes, one lock at a time, ascending)", log.steps, want)
	}
	log.steps = nil
	f.sweep(t) // t-1 and t-2 are within their grace: the bound goes to t-3 and t-4
	want = []string{"begin", "lock t-3", "end", "begin", "lock t-4", "end"}
	if !slices.Equal(log.steps, want) {
		t.Fatalf("second pass steps = %v, want %v", log.steps, want)
	}
	f.sweep(t)
	for _, id := range []string{"t-1", "t-2", "t-3", "t-4", "t-5"} {
		if f.task(t, id).EquipmentWaitSince() == nil {
			t.Fatalf("%s was never noted after three passes", id)
		}
	}
}

// A covered task early in the id order never starves a waiting one behind it.
func TestSweepEquipmentWaits_CoveredTasksDoNotStarveTheBatch(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.uc.Batch = 1
	f.signOn("s1", "u1", "WH1", shared.NewCapabilitySet("access:LIFT_HIGH"))
	for _, id := range []string{"a-1", "a-2", "a-3"} {
		f.pending(id, "access:LIFT_HIGH") // covered
	}
	f.pending("z-1", "hu:pallet") // not covered
	f.sweep(t)
	if f.task(t, "z-1").EquipmentWaitSince() == nil {
		t.Fatal("the uncovered task behind three covered ones must be noted in the first pass")
	}
}

// Candidates are read in pages, so a pool larger than a page is still swept.
func TestSweepEquipmentWaits_ReadsEveryPage(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.uc.Page = 2
	for _, id := range []string{"t-1", "t-2", "t-3", "t-4", "t-5"} {
		f.pending(id, ewNeeds...)
	}
	f.sweep(t)
	for _, id := range []string{"t-1", "t-2", "t-3", "t-4", "t-5"} {
		if f.task(t, id).EquipmentWaitSince() == nil {
			t.Fatalf("%s was not reached through the pages", id)
		}
	}
}

func TestSweepEquipmentWaits_ACandidateReadFailureIsReturned(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.uc.Tasks = ewFailCandidates{TaskRepo: f.tasks}
	if _, err := f.uc.Execute(f.ctx); err == nil {
		t.Fatal("a failed candidate read must fail the pass")
	}
}

// Coverage is per site within one pass: a site that is covered says nothing
// about another one read in the same pass.
func TestSweepEquipmentWaits_EachSiteIsReadOnItsOwnInOnePass(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	f.pendingAt("a-wh1", "WH1", ewNeeds...)
	f.pendingAt("b-wh2", "WH2", ewNeeds...)
	f.signOn("s1", "u1", "WH1", ewLiftAll)
	f.sweep(t)
	if f.task(t, "a-wh1").EquipmentWaitSince() != nil {
		t.Fatal("the covered site's task must not be noted")
	}
	if f.task(t, "b-wh2").EquipmentWaitSince() == nil {
		t.Fatal("the uncovered site's task must be noted, whatever the other site holds")
	}
}

// One unlocked coverage read per site per pass, however many tasks the site has;
// each written task then re-reads under its lock.
func TestSweepEquipmentWaits_ReadsTheSiteOncePerPassBeforeTheLocks(t *testing.T) {
	f := newEWFixture(usecases.EquipmentOn)
	counting := &ewFlipSites{EquipmentSiteGrants: f.store}
	f.uc.Sites = counting
	for _, id := range []string{"t-1", "t-2", "t-3"} {
		f.pending(id, ewNeeds...)
	}
	f.sweep(t)
	if want := 1 + 3; counting.calls != want {
		t.Fatalf("coverage reads = %d, want %d (one per site, then one per written task under its lock)", counting.calls, want)
	}
}
