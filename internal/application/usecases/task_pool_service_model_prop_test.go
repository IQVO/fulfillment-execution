package usecases_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/pathcatalog"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

const svcLease = 60 * time.Second

// svcWire records, per Publish call, the domain events and the CloudEvents the real Kafka
// encoder makes of them (decoded back with cloudevents.Decode): what the outbox would ship.
type svcWire struct {
	enc    *kafka.Publisher
	events []shared.DomainEvent
	wire   []string // "<type suffix> <subject>"
	ids    map[string]bool
	err    error
}

func (w *svcWire) Publish(ctx context.Context, evts ...shared.DomainEvent) error {
	w.events = append(w.events, evts...)
	encs, err := w.enc.Encode(ctx, evts...)
	if err != nil {
		w.err = err
		return err
	}
	for _, e := range encs {
		ev, err := cloudevents.Decode(e.Value)
		if err != nil {
			w.err = fmt.Errorf("decode %s: %w", e.EventType, err)
			return w.err
		}
		if w.ids[ev.ID()] {
			w.err = fmt.Errorf("duplicate CloudEvents id %s", ev.ID())
		}
		w.ids[ev.ID()] = true
		typ := ev.Type()
		if !strings.HasPrefix(typ, "com.warehouse.") || typ != e.EventType || string(e.Key) != ev.Subject() {
			w.err = fmt.Errorf("envelope type %q (encoded %q) key %q subject %q", typ, e.EventType, e.Key, ev.Subject())
		}
		name := typ[strings.LastIndex(typ, ".")+1:]
		if !strings.HasSuffix(typ, ".task."+name) {
			w.err = fmt.Errorf("type %q is not a task event", typ)
		}
		w.wire = append(w.wire, name+" "+ev.Subject())
	}
	return nil
}

// svcTask is the model's view of one pooled task.
type svcTask struct {
	id     shared.TaskId
	typ    task.Type
	cpt    time.Time
	status task.Status
	owner  shared.StationId
	expiry time.Time
}

// svcModel is the oracle of the task pool service: which WorkReleased ids were applied, the
// tasks they created, and each task's lease, advanced by the documented use-case rules.
type svcModel struct {
	ctx      context.Context
	clock    *memory.FixedClock
	tasks    *memory.TaskRepo
	wire     *svcWire
	release  *usecases.ApplyWorkReleased
	claimUC  *usecases.ClaimNext
	renewUC  *usecases.RenewLease
	complete *usecases.CompleteTask
	expireUC *usecases.ExpireLeases

	applied map[string]bool
	pool    map[shared.TaskId]*svcTask
	outcome string
}

var svcStationCaps = map[shared.StationId][]shared.Capability{"s1": {"pick", "pack"}, "s2": {"pick"}}

var svcPathType = map[string]task.Type{"pick": task.Pick, "PICK-zone-a": task.Pick, "pack": task.Pack}

func (m *svcModel) state() string { return m.outcome }

func (m *svcModel) now() time.Time { return m.clock.Now() }

func (m *svcModel) expect(t *rapid.T, op string, got, want error) {
	switch {
	case want != nil && !errors.Is(got, want):
		t.Fatalf("%s: got %v, want %v", op, got, want)
	case want == nil && got != nil:
		t.Fatalf("%s: unexpected %v", op, got)
	}
}

// expectEmitted compares what the last command published (domain events in any order, and the
// wire messages) with the model's prediction, then clears the recorder.
func (m *svcModel) expectEmitted(t *rapid.T, op string, events []shared.DomainEvent, wire []string) {
	key := func(es []shared.DomainEvent) []string {
		out := make([]string, 0, len(es))
		for _, e := range es {
			out = append(out, fmt.Sprintf("%#v", e))
		}
		sort.Strings(out)
		return out
	}
	gotWire, wantWire := append([]string{}, m.wire.wire...), append([]string{}, wire...)
	sort.Strings(gotWire)
	sort.Strings(wantWire)
	if m.wire.err != nil || !reflect.DeepEqual(key(m.wire.events), key(events)) || !reflect.DeepEqual(gotWire, wantWire) {
		t.Fatalf("%s published\n events %v\n wire   %v (err %v)\nwant\n events %v\n wire   %v", op, key(m.wire.events), gotWire, m.wire.err, key(events), wantWire)
	}
	m.wire.events, m.wire.wire = nil, nil
}

func (m *svcModel) taskIds() []shared.TaskId {
	ids := make([]shared.TaskId, 0, len(m.pool)+1)
	for id := range m.pool {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return append(ids, "t-unknown")
}

func (m *svcModel) tick(t *rapid.T) {
	m.clock.Advance(time.Duration(rapid.IntRange(0, 50).Draw(t, "tickSec")) * time.Second)
	m.outcome = "tick"
	m.expectEmitted(t, "tick", nil, nil)
}

// releaseWork applies a WorkReleased event: event ids repeat (a redelivery) and one path is
// not in the catalogue.
func (m *svcModel) releaseWork(t *rapid.T) {
	evId := rapid.SampledFrom([]string{"ev-1", "ev-2", "ev-3", "ev-4", "ev-5"}).Draw(t, "eventId")
	path := rapid.SampledFrom([]string{"pick", "PICK-zone-a", "pack", "pick", "unknown-path"}).Draw(t, "path")
	cpt := m.now().Add(time.Duration(rapid.IntRange(1, 3).Draw(t, "cptHours")) * time.Hour)
	err := m.release.Execute(m.ctx, usecases.WorkReleasedRequest{EventId: evId, PathId: path, WorkUnitId: "wu-" + evId, CPT: cpt})
	typ, known := svcPathType[path]
	switch {
	case m.applied[evId]:
		m.expect(t, "redelivered "+evId, err, nil)
		m.expectEmitted(t, "redelivered "+evId, nil, nil)
		m.outcome = "replayed"
		return
	case !known:
		m.expect(t, "release on "+path, err, pathcatalog.ErrUnknownPath)
		m.expectEmitted(t, "release on "+path, nil, nil)
		m.outcome = "refused-path"
		return
	}
	m.expect(t, "release "+evId, err, nil)
	created, _ := m.tasks.FindByOrderRef(m.ctx, shared.OrderRef("wu-"+evId))
	if len(created) != 1 || m.pool[created[0].Id()] != nil {
		t.Fatalf("release %s created %d tasks (fresh id: %v)", evId, len(created), len(created) == 1 && m.pool[created[0].Id()] == nil)
	}
	id := created[0].Id()
	m.applied[evId] = true
	m.pool[id] = &svcTask{id: id, typ: typ, cpt: cpt, status: task.Pending}
	m.expectEmitted(t, "release "+evId, []shared.DomainEvent{shared.NewTaskCreated(id, m.now()), shared.NewTaskAvailable(id, m.now())}, nil)
	m.outcome = "released"
}

func (m *svcModel) live(tk *svcTask) bool {
	return tk.status == task.Claimed && m.now().Before(tk.expiry)
}

func (m *svcModel) available(tk *svcTask) bool {
	return tk.status == task.Pending || (tk.status == task.Claimed && !m.live(tk))
}

// nextFor is the claim the model predicts: the earliest-CPT available task of the type (id
// order inside a band), provided the station holds what the path requires.
func (m *svcModel) nextFor(st shared.StationId, typ task.Type) *svcTask {
	var best *svcTask
	for _, tk := range m.pool {
		if tk.typ != typ || !m.available(tk) {
			continue
		}
		if best == nil || tk.cpt.Before(best.cpt) || (tk.cpt.Equal(best.cpt) && tk.id < best.id) {
			best = tk
		}
	}
	need := map[task.Type]shared.Capability{task.Pick: "pick", task.Pack: "pack"}[typ]
	for _, c := range svcStationCaps[st] {
		if c == need {
			return best
		}
	}
	return nil
}

func (m *svcModel) claim(t *rapid.T) {
	st := rapid.SampledFrom([]shared.StationId{"s1", "s2", "ghost"}).Draw(t, "station")
	typ := rapid.SampledFrom([]task.Type{task.Pick, task.Pack}).Draw(t, "type")
	got, err := m.claimUC.Execute(m.ctx, st, typ)
	op := fmt.Sprintf("claim %s by %s", typ, st)
	if _, known := svcStationCaps[st]; !known {
		m.expect(t, op, err, usecases.ErrStationNotFound)
		m.expectEmitted(t, op, nil, nil)
		m.outcome = "claim-refused"
		return
	}
	want := m.nextFor(st, typ)
	if want == nil {
		m.expect(t, op, err, usecases.ErrNoClaimableTask)
		m.expectEmitted(t, op, nil, nil)
		m.outcome = "claim-refused"
		return
	}
	m.expect(t, op, err, nil)
	if got == nil || got.Id() != want.id {
		t.Fatalf("%s claimed %v, want %s", op, got, want.id)
	}
	want.status, want.owner, want.expiry = task.Claimed, st, m.now().Add(svcLease)
	m.expectEmitted(t, op, []shared.DomainEvent{shared.NewTaskClaimed(want.id, st, m.now())}, []string{"TaskClaimed " + string(want.id)})
	m.outcome = "claimed"
}

// leaseRule is the refusal shared by renew and complete; neither use case persists a refused
// call, so an expired lease stays in the repository (still claimable) until ExpireLeases runs.
func (m *svcModel) leaseRule(tk *svcTask, st shared.StationId) error {
	switch {
	case tk == nil:
		return usecases.ErrTaskNotFound
	case tk.status == task.Completed:
		return task.ErrAlreadyCompleted
	case !m.live(tk):
		return task.ErrNotClaimed
	case tk.owner != st:
		return task.ErrNotOwner
	}
	return nil
}

func (m *svcModel) renew(t *rapid.T) {
	id := rapid.SampledFrom(m.taskIds()).Draw(t, "task")
	st := rapid.SampledFrom([]shared.StationId{"s1", "s2"}).Draw(t, "station")
	err := m.renewUC.Execute(m.ctx, id, st)
	want := m.leaseRule(m.pool[id], st)
	m.expect(t, "renew "+string(id), err, want)
	if want == nil {
		m.pool[id].expiry = m.now().Add(svcLease)
	}
	m.expectEmitted(t, "renew", nil, nil)
	m.outcome = "renewed"
}

// completeTask: a completion replayed after success is refused with ErrAlreadyCompleted and
// publishes nothing (no second TaskCompleted).
func (m *svcModel) completeTask(t *rapid.T) {
	id := rapid.SampledFrom(m.taskIds()).Draw(t, "task")
	st := rapid.SampledFrom([]shared.StationId{"s1", "s2"}).Draw(t, "station")
	tk := m.pool[id]
	if tk != nil && m.live(tk) && rapid.IntRange(0, 2).Draw(t, "byOwner") > 0 {
		st = tk.owner
	}
	err := m.complete.Execute(m.ctx, id, st)
	want := m.leaseRule(tk, st)
	m.expect(t, "complete "+string(id), err, want)
	if want != nil {
		m.expectEmitted(t, "refused complete", nil, nil)
		m.outcome = "complete-refused"
		if errors.Is(want, task.ErrAlreadyCompleted) {
			m.outcome = "complete-replayed"
		}
		return
	}
	tk.status, tk.owner = task.Completed, ""
	m.expectEmitted(t, "complete "+string(id), []shared.DomainEvent{shared.NewTaskCompleted(id, st, m.now())}, []string{"TaskCompleted " + string(id)})
	m.outcome = "completed"
}

func (m *svcModel) expire(t *rapid.T) {
	n, err := m.expireUC.Execute(m.ctx)
	m.expect(t, "expire", err, nil)
	var want []shared.DomainEvent
	for _, tk := range m.pool {
		if tk.status == task.Claimed && !m.live(tk) {
			tk.status, tk.owner = task.Pending, ""
			want = append(want, shared.NewLeaseExpired(tk.id, m.now()), shared.NewTaskAvailable(tk.id, m.now()))
		}
	}
	if n != len(want)/2 {
		t.Fatalf("ExpireLeases freed %d, model %d", n, len(want)/2)
	}
	m.expectEmitted(t, "expire", want, nil)
	m.outcome = "expire-none"
	if n > 0 {
		m.outcome = "expired"
	}
}

// check: every task in the repository matches the model (status, owner and expiry of the
// lease), and nothing was published outside a command.
func (m *svcModel) check(t *rapid.T) {
	for id, want := range m.pool {
		got, err := m.tasks.FindById(m.ctx, id)
		if err != nil || got == nil {
			t.Fatalf("task %s missing from the repository: %v", id, err)
		}
		lease := got.Lease()
		ok := got.Status() == want.status && got.Type() == want.typ && got.CPT().Time().Equal(want.cpt) && (lease != nil) == (want.status == task.Claimed)
		if ok && lease != nil {
			ok = lease.StationId == want.owner && lease.Expiry.Equal(want.expiry)
		}
		if !ok {
			t.Fatalf("task %s: status %s type %s lease %+v; model %+v", id, got.Status(), got.Type(), lease, *want)
		}
	}
	if len(m.wire.events) > 0 {
		t.Fatalf("events published outside a command: %v", m.wire.events)
	}
}

func newSvcModel() *svcModel {
	ctx := context.Background()
	tasks, stations := memory.NewTaskRepo(), memory.NewStationRepo()
	for id, caps := range svcStationCaps {
		_ = stations.Save(ctx, station.New(id, shared.NewCapabilitySet(caps...)))
	}
	clock := memory.NewFixedClock(time.Date(2026, 5, 4, 8, 0, 0, 0, time.UTC))
	n, ceN := 0, 0
	newCeId := func() string { ceN++; return fmt.Sprintf("ce-%d", ceN) }
	wire := &svcWire{enc: kafka.NewPublisherWithWriter(nil, tasks, stations, newCeId), ids: map[string]bool{}}
	create := &usecases.CreateTask{Tasks: tasks, Publisher: wire, Clock: clock, NewId: func() shared.TaskId { n++; return shared.TaskId(fmt.Sprintf("t-%d", n)) }}
	cat := pathcatalog.New([]pathcatalog.PathDefinition{
		{Id: "PICK", MatchPrefix: "pick", Direct: true, RequiredCapabilities: []string{"pick"}},
		{Id: "PACK", MatchPrefix: "pack", Direct: true, RequiredCapabilities: []string{"pack"}},
	})
	return &svcModel{
		ctx: ctx, clock: clock, tasks: tasks, wire: wire,
		release:  &usecases.ApplyWorkReleased{CreateTask: create, Processed: memory.NewProcessedEventsRepo(), Catalogue: cat},
		claimUC:  &usecases.ClaimNext{Tasks: tasks, Stations: stations, Publisher: wire, Clock: clock, LeaseDuration: svcLease},
		renewUC:  &usecases.RenewLease{Tasks: tasks, Clock: clock, LeaseDuration: svcLease},
		complete: &usecases.CompleteTask{Tasks: tasks, Publisher: wire, Clock: clock},
		expireUC: &usecases.ExpireLeases{Tasks: tasks, Publisher: wire, Clock: clock},
		applied:  map[string]bool{}, pool: map[shared.TaskId]*svcTask{},
	}
}

func runServiceModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		m := newSvcModel()
		cov.repeat(t, map[string]func(*rapid.T){
			"release": m.releaseWork, "claim": m.claim, "renew": m.renew, "complete": m.completeTask, "expire": m.expire, "tick": m.tick,
		}, m.check, m.state)
	})
}

// TestTaskPoolServiceModelProp drives the task pool use cases (ApplyWorkReleased, ClaimNext,
// RenewLease, CompleteTask, ExpireLeases) over the in-memory adapters against a model of the
// pool: a redelivered WorkReleased id (its idempotency key) is a no-op success with no second
// task and no event, an unknown path creates nothing and leaves the id unclaimed, a claim takes
// the earliest-CPT task the station can work, only the owner of a live lease renews or
// completes, a replayed completion publishes nothing, and every published event (and the
// CloudEvents the real encoder makes of it: type, subject, count, unique ids) is the predicted one.
func TestTaskPoolServiceModelProp(t *testing.T) { runServiceModel(t, nil) }

// TestTaskPoolServiceModelPropCoverage: every use case runs and every outcome is reached.
func TestTaskPoolServiceModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runServiceModel(t, cov)
	cov.require(t, "released", "replayed", "refused-path", "claimed", "claim-refused", "completed", "complete-replayed", "complete-refused", "expired", "renewed")
}
