package usecases_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// The fixture of the equipment wait sweep (ADR 0079): in-memory repos, the real
// in-memory equipment copy (site grants), a recording observer and a buffered
// publisher. Names start with ew so they never collide with the other fixtures
// of this package.

const (
	ewGrace   = 5 * time.Minute
	ewStation = shared.StationId("S-12")
	ewWho     = station.OccupantId("A-100")
)

var (
	ewNeeds   = []shared.Capability{"access:LIFT_HIGH", "hu:pallet"}
	ewLiftAll = shared.NewCapabilitySet("access:LIFT_HIGH", "hu:pallet", "equip:reach-truck")
)

type ewObserver struct{ reported, would []string }

func (o *ewObserver) WaitReported(_ context.Context, tt task.Type) {
	o.reported = append(o.reported, string(tt))
}
func (o *ewObserver) WaitWouldReport(_ context.Context, tt task.Type) {
	o.would = append(o.would, string(tt))
}

var _ ports.EquipmentWaitObserver = (*ewObserver)(nil)

type ewFixture struct {
	tasks     *memory.TaskRepo
	store     *equipmentcopy.MemoryStore
	publisher *events.BufferedPublisher
	clock     *memory.FixedClock
	obs       *ewObserver
	log       *ewRecorder
	uc        *usecases.SweepEquipmentWaits
	ctx       context.Context
	version   map[string]int64
}

func newEWFixture(mode usecases.EquipmentMode, sites ...string) *ewFixture {
	f := &ewFixture{
		tasks: memory.NewTaskRepo(), store: equipmentcopy.NewMemoryStore(), publisher: events.NewBufferedPublisher(),
		clock: memory.NewFixedClock(epoch), obs: &ewObserver{}, log: &ewRecorder{}, ctx: context.Background(), version: map[string]int64{},
	}
	f.uc = &usecases.SweepEquipmentWaits{
		Tasks: f.tasks, Sites: f.store, Publisher: f.publisher, Clock: f.clock,
		Policy: usecases.EquipmentPolicy{Mode: mode, Sites: sites}, Grace: ewGrace, Observer: f.obs,
		Logger: slog.New(f.log),
	}
	return f
}

// pending seeds a Pending PICK at WH1 needing the capabilities, created at the
// fixture clock.
func (f *ewFixture) pending(id string, needs ...shared.Capability) *task.Task {
	return f.pendingAt(id, "WH1", needs...)
}

func (f *ewFixture) pendingAt(id, site string, needs ...shared.Capability) *task.Task {
	tk := task.New(shared.TaskId(id), task.Pick, shared.NewCPT(epoch.Add(time.Hour)), shared.OrderRef("o-"+id),
		shared.NewCapabilitySet(append([]shared.Capability{"pick"}, needs...)...), false, false)
	plan, err := task.NewPickPlan("SKU-1", 1, "EACH", site, site+"-A-01-01-01-06-01")
	if err != nil {
		panic(err)
	}
	tk = tk.WithPickPlan(&plan, 0)
	if err := f.tasks.Save(f.ctx, tk); err != nil {
		panic(err)
	}
	return tk
}

// signOn records an open session at a unit of the site, as the copy would after
// EquipmentSignedOn (the unit row carries the site).
func (f *ewFixture) signOn(session, unit, site string, caps shared.CapabilitySet) {
	if _, err := f.store.StartSession(f.ctx, ports.EquipmentSessionStart{SessionId: session, UnitId: unit, StationId: string(ewStation),
		AssociateId: string(ewWho), Capabilities: caps, StartedAt: epoch.Add(-time.Hour)}); err != nil {
		panic(err)
	}
	f.unitStatus(unit, site, "IN_USE")
}

func (f *ewFixture) unitStatus(unit, site, status string) {
	f.version[unit]++
	if _, err := f.store.RecordUnitStatus(f.ctx, ports.EquipmentUnitStatus{UnitId: unit, Site: site, Status: status, Version: f.version[unit], At: epoch}); err != nil {
		panic(err)
	}
}

func (f *ewFixture) signOff(session, unit string) {
	if _, err := f.store.EndSession(f.ctx, ports.EquipmentSessionEnd{SessionId: session, UnitId: unit, StationId: string(ewStation),
		AssociateId: string(ewWho), EndedAt: f.clock.Now()}); err != nil {
		panic(err)
	}
}

func (f *ewFixture) task(t tb, id string) *task.Task {
	t.Helper()
	tk, err := f.tasks.FindById(f.ctx, shared.TaskId(id))
	if err != nil || tk == nil {
		t.Fatalf("task %s: %v %v", id, tk, err)
	}
	return tk
}

func (f *ewFixture) sweep(t tb) int {
	t.Helper()
	n, err := f.uc.Execute(f.ctx)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	return n
}

// at moves the clock to epoch + d.
func (f *ewFixture) at(d time.Duration) { f.clock.Set(epoch.Add(d)) }

func (f *ewFixture) waiting() []shared.TaskWaitingForEquipment {
	var out []shared.TaskWaitingForEquipment
	for _, e := range f.publisher.Events() {
		if w, ok := e.(shared.TaskWaitingForEquipment); ok {
			out = append(out, w)
		}
	}
	return out
}

func (f *ewFixture) wantNames(t tb, want ...string) {
	t.Helper()
	var got []string
	for _, e := range f.publisher.Events() {
		got = append(got, e.EventName())
	}
	if !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

var errEW = errors.New("storage down")

// ewLocks records, in call order, every row lock the sweep takes on a task and
// the boundaries of every unit of work, so a test can see that one lock is held
// at a time and in which order.
type ewLocks struct {
	mu    sync.Mutex
	steps []string
}

func (l *ewLocks) add(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.steps = append(l.steps, s)
}

type ewLoggedTasks struct {
	ports.TaskRepo
	log *ewLocks
}

func (r ewLoggedTasks) FindById(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	r.log.add("lock " + string(id))
	return r.TaskRepo.FindById(ctx, id)
}

type ewScopes struct{ log *ewLocks }

func (u ewScopes) Execute(ctx context.Context, fn func(ctx context.Context) error) error {
	u.log.add("begin")
	err := fn(ctx)
	u.log.add("end")
	return err
}

// ewStale answers the candidate read from a snapshot taken earlier, the way an
// unlocked read does when the world moves before the lock is taken.
type ewStale struct {
	ports.TaskRepo
	snapshot []*task.Task
}

func (r ewStale) FindEquipmentWaitCandidates(_ context.Context, after shared.TaskId, _ int) ([]*task.Task, error) {
	var out []*task.Task
	for _, t := range r.snapshot {
		if t.Id() > after {
			out = append(out, t)
		}
	}
	return out, nil
}

// ewFlipSites reads uncovered for the first n calls and covered afterwards: a
// session that signs on between the unlocked read and the locked re-check.
type ewFlipSites struct {
	ports.EquipmentSiteGrants
	uncoveredReads int
	calls          int
}

func (s *ewFlipSites) GrantsAtSite(ctx context.Context, site string, at time.Time) (shared.CapabilitySet, error) {
	s.calls++
	if s.calls <= s.uncoveredReads {
		return shared.CapabilitySet{}, nil
	}
	return s.EquipmentSiteGrants.GrantsAtSite(ctx, site, at)
}

type ewFailSites struct{}

func (ewFailSites) GrantsAtSite(context.Context, string, time.Time) (shared.CapabilitySet, error) {
	return nil, errEW
}

type ewPanicTasks struct{ ports.TaskRepo }

func (ewPanicTasks) FindEquipmentWaitCandidates(context.Context, shared.TaskId, int) ([]*task.Task, error) {
	panic("the sweep must read nothing when the policy is off")
}

type ewPanicSites struct{}

func (ewPanicSites) GrantsAtSite(context.Context, string, time.Time) (shared.CapabilitySet, error) {
	panic("the sweep must read no grants when the policy is off")
}

type ewFailCandidates struct{ ports.TaskRepo }

func (ewFailCandidates) FindEquipmentWaitCandidates(context.Context, shared.TaskId, int) ([]*task.Task, error) {
	return nil, errEW
}

// ewRecorder is a slog.Handler that keeps every record, so a test can look at
// the raw attribute values (a text handler would escape a line break and hide
// whether the code sanitised it).
type ewRecorder struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (r *ewRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (r *ewRecorder) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recs = append(r.recs, rec.Clone())
	return nil
}
func (r *ewRecorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *ewRecorder) WithGroup(string) slog.Handler      { return r }

func (r *ewRecorder) records() []slog.Record {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.recs)
}

// has reports whether a record of that level has the word in its message.
func (r *ewRecorder) has(level slog.Level, word string) bool {
	for _, rec := range r.records() {
		if rec.Level == level && strings.Contains(rec.Message, word) {
			return true
		}
	}
	return false
}
