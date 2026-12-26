package usecases

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

const (
	// DefaultEquipmentWaitBatch bounds how many tasks one pass writes (stamps,
	// clears and reports together), so a large backlog is worked off over
	// several passes and a pass cannot hold the pool (ADR 0079 decision 6).
	DefaultEquipmentWaitBatch = 100
	// DefaultEquipmentWaitPage is how many candidates one unlocked read
	// returns; the sweep pages through all of them by id.
	DefaultEquipmentWaitPage = 200
)

// SweepEquipmentWaits is the Clock-driven sweep that reports a Pending task
// waiting for equipment nobody at its site holds, once per wait episode, as
// TaskWaitingForEquipment (ADR 0079). It never changes a task's lifecycle: it
// only stamps the task's wait episode and publishes a fact.
//
// The sweep reads its candidates without a lock, in id order, then handles each
// task it has to write in its OWN unit of work: the row lock (FindById), a
// re-check of every condition against the locked task and a fresh coverage read,
// then the stamp, the save and the publish. One lock is taken at a time, in
// ascending id, and none is held across tasks.
type SweepEquipmentWaits struct {
	Tasks ports.TaskRepo
	// Sites is the local copy of what each site's usable sessions grant.
	Sites     ports.EquipmentSiteGrants
	Publisher ports.EventPublisher
	Clock     ports.Clock
	// UnitOfWork brackets each written task; nil runs it directly.
	UnitOfWork ports.UnitOfWork
	// Policy is the claim's own policy: off does nothing and reads nothing,
	// shadow counts what on would consider stalled, on stamps and reports.
	Policy EquipmentPolicy
	// Grace is how long a task must have been seen waiting before it is
	// reported (EQUIPMENT_WAIT_GRACE, five minutes by default in the chart).
	Grace time.Duration
	// Batch bounds the tasks written in one pass; Page the candidates per
	// read. Zero means the defaults.
	Batch int
	Page  int
	// Observer counts reports and would-be reports; nil records nothing.
	Observer ports.EquipmentWaitObserver
	Logger   *slog.Logger
}

func (uc *SweepEquipmentWaits) logger() *slog.Logger {
	if uc.Logger != nil {
		return uc.Logger
	}
	return slog.Default()
}

func (uc *SweepEquipmentWaits) batch() int {
	if uc.Batch > 0 {
		return uc.Batch
	}
	return DefaultEquipmentWaitBatch
}

func (uc *SweepEquipmentWaits) page() int {
	if uc.Page > 0 {
		return uc.Page
	}
	return DefaultEquipmentWaitPage
}

// waitAction is what a pass has to do to a task.
type waitAction int

const (
	waitNone   waitAction = iota // nothing: covered and never seen, or still within the grace
	waitNote                     // first sighting: stamp equipment_wait_since
	waitClear                    // found covered again: forget the sighting
	waitReport                   // the grace has run: report the episode
)

// Execute runs one pass and returns how many tasks it reported. Under shadow it
// returns 0 after counting; a failure of that computation is a WARN and never an
// error. Under on a failed coverage read fails the pass: a stall reported on a
// failed read would be a false fact.
func (uc *SweepEquipmentWaits) Execute(ctx context.Context) (int, error) {
	if !uc.Policy.active() {
		return 0, nil
	}
	n, err := uc.sweep(ctx)
	if err != nil && uc.Policy.Mode == EquipmentShadow {
		uc.logger().WarnContext(ctx, "equipment wait sweep (shadow): could not compute what policy on would report; nothing was changed",
			"error", logSafe(err.Error()))
		return 0, nil
	}
	return n, err
}

func (uc *SweepEquipmentWaits) sweep(ctx context.Context) (int, error) {
	now := uc.Clock.Now()
	coverage := map[string]shared.CapabilitySet{}
	reported, writes := 0, 0
	after := shared.TaskId("")
	for {
		page, err := uc.Tasks.FindEquipmentWaitCandidates(ctx, after, uc.page())
		if err != nil {
			return reported, err
		}
		for _, t := range page {
			after = t.Id()
			did, err := uc.visit(ctx, t, now, coverage)
			if err != nil {
				return reported, err
			}
			if did == waitNone {
				continue
			}
			if did == waitReport {
				reported++
			}
			if writes++; writes >= uc.batch() {
				return reported, nil
			}
		}
		if len(page) < uc.page() {
			return reported, nil
		}
	}
}

// visit looks at one candidate from the unlocked read and, only when a write is
// needed under policy on, does it in the task's own unit of work. It returns
// what was written.
func (uc *SweepEquipmentWaits) visit(ctx context.Context, t *task.Task, now time.Time, coverage map[string]shared.CapabilitySet) (waitAction, error) {
	site, ok := uc.subject(t)
	if !ok {
		return waitNone, nil
	}
	held, ok := coverage[site]
	if !ok {
		var err error
		if held, err = uc.Sites.GrantsAtSite(ctx, site, now); err != nil {
			return waitNone, err
		}
		coverage[site] = held
	}
	missing := missingNeeds(t, held)
	if uc.Policy.Mode == EquipmentShadow {
		uc.countWouldReport(ctx, t, site, missing)
		return waitNone, nil
	}
	if uc.decide(t, missing, now) == waitNone {
		return waitNone, nil
	}
	return uc.write(ctx, t.Id(), now)
}

// subject returns the site of a task the sweep looks at: it needs equipment and
// falls under the policy by the same site rule the claim applies.
func (uc *SweepEquipmentWaits) subject(t *task.Task) (string, bool) {
	if len(t.EquipmentNeeds()) == 0 || !uc.Policy.subject(t) {
		return "", false
	}
	return siteOfTask(t)
}

// missingNeeds is the task's equipment needs minus what the site holds, sorted.
func missingNeeds(t *task.Task, held shared.CapabilitySet) []string {
	var missing []string
	for c := range t.EquipmentNeeds() {
		if !held.Contains(c) {
			missing = append(missing, string(c))
		}
	}
	slices.Sort(missing)
	return missing
}

// decide is the whole rule, pure: what to do to a Pending task given what is
// missing at its site now.
func (uc *SweepEquipmentWaits) decide(t *task.Task, missing []string, now time.Time) waitAction {
	switch {
	case t.Status() != task.Pending || t.EquipmentWaitReportedAt() != nil:
		return waitNone
	case len(missing) == 0 && t.EquipmentWaitSince() != nil:
		return waitClear
	case len(missing) == 0:
		return waitNone
	case t.EquipmentWaitSince() == nil:
		return waitNote
	case t.EquipmentWaitDue(now, uc.Grace):
		return waitReport
	}
	return waitNone
}

// write handles one task under its row lock, in its own unit of work: the lock,
// the re-check with a fresh coverage read, the stamp, the save and the publish.
// Whoever commits first wins: a task claimed since the unlocked read is found
// Claimed here and left alone.
func (uc *SweepEquipmentWaits) write(ctx context.Context, id shared.TaskId, now time.Time) (waitAction, error) {
	did, taskType := waitNone, task.Type("")
	err := atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		t, err := uc.Tasks.FindById(ctx, id)
		if err != nil || t == nil {
			return err
		}
		site, ok := uc.subject(t)
		if !ok {
			return nil
		}
		held, err := uc.Sites.GrantsAtSite(ctx, site, now)
		if err != nil {
			return err
		}
		missing := missingNeeds(t, held)
		act := uc.decide(t, missing, now)
		if act == waitNone {
			return nil
		}
		if err := uc.apply(ctx, t, act, site, missing, now); err != nil {
			return err
		}
		did, taskType = act, t.Type()
		return nil
	})
	if err != nil {
		return waitNone, err
	}
	if did == waitReport && uc.Observer != nil {
		uc.Observer.WaitReported(ctx, taskType)
	}
	return did, nil
}

// apply changes the locked task, saves it and, for a report, publishes the fact
// in the same unit of work.
func (uc *SweepEquipmentWaits) apply(ctx context.Context, t *task.Task, act waitAction, site string, missing []string, now time.Time) error {
	switch act {
	case waitNote:
		if err := t.NoteEquipmentWait(now); err != nil {
			return err
		}
	case waitClear:
		t.ClearEquipmentWaitSince()
	case waitReport:
		if err := t.ReportEquipmentWait(now); err != nil {
			return err
		}
	}
	if err := uc.Tasks.Save(ctx, t); err != nil {
		return err
	}
	if act != waitReport {
		return nil
	}
	return uc.Publisher.Publish(ctx, shared.NewTaskWaitingForEquipment(t.Id(), string(t.Type()), site, missing, t.CPT().Time(), now))
}

// countWouldReport is the shadow measurement: a task policy on would consider
// stalled right now. Nothing is stored, so the grace cannot apply and every
// pass counts every task uncovered at that moment. Every external value goes
// through logSafe before it reaches a log line.
func (uc *SweepEquipmentWaits) countWouldReport(ctx context.Context, t *task.Task, site string, missing []string) {
	if len(missing) == 0 {
		return
	}
	uc.logger().DebugContext(ctx, "equipment wait sweep (shadow): policy on would consider this task stalled",
		"task_id", logSafe(string(t.Id())), "site_id", logSafe(site), "task_type", logSafe(string(t.Type())))
	if uc.Observer != nil {
		uc.Observer.WaitWouldReport(ctx, t.Type())
	}
}
