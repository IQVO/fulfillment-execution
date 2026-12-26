package usecases_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
	"github.com/claudioed/fulfillment-execution/internal/domain/workbatch"
)

// The fixture of the lease release (ADR 0076): in-memory repos, the real
// in-memory equipment copy (grants and session reads), a recording observer
// and a buffered publisher. Names start with rl so they never collide with the
// other fixtures of this package.

const (
	rlStation = shared.StationId("S-12")
	rlWho     = station.OccupantId("A-100")
	rlUnit1   = "unit-rt01"
	rlUnit2   = "unit-rt02"
)

var rlLiftCaps = shared.NewCapabilitySet("access:LIFT_HIGH", "equip:reach-truck", "hu:pallet")

type rlObserver struct {
	released, would []string // "<task type>/<reason>"
}

func (o *rlObserver) LeaseReleased(_ context.Context, tt task.Type, reason string) {
	o.released = append(o.released, string(tt)+"/"+reason)
}
func (o *rlObserver) ReleaseWouldApply(_ context.Context, tt task.Type, reason string) {
	o.would = append(o.would, string(tt)+"/"+reason)
}

var _ ports.EquipmentReleaseObserver = (*rlObserver)(nil)

type rlFixture struct {
	tasks     *memory.TaskRepo
	stations  *memory.StationRepo
	batches   *memory.WorkBatchRepo
	store     *equipmentcopy.MemoryStore
	publisher *events.BufferedPublisher
	clock     *memory.FixedClock
	obs       *rlObserver
	uc        *usecases.ReleaseLeasesWithoutEquipment
	ctx       context.Context
	version   map[string]int64
}

func newRLFixture(mode usecases.EquipmentMode, sites ...string) *rlFixture {
	f := &rlFixture{
		tasks: memory.NewTaskRepo(), stations: memory.NewStationRepo(), batches: memory.NewWorkBatchRepo(),
		store: equipmentcopy.NewMemoryStore(), publisher: events.NewBufferedPublisher(), clock: memory.NewFixedClock(epoch),
		obs: &rlObserver{}, ctx: context.Background(), version: map[string]int64{},
	}
	f.uc = &usecases.ReleaseLeasesWithoutEquipment{
		Tasks: f.tasks, Batches: f.batches, Stations: f.stations, Sessions: f.store, Grants: f.store,
		Publisher: f.publisher, Clock: f.clock, Policy: usecases.EquipmentPolicy{Mode: mode, Sites: sites}, Observer: f.obs,
	}
	f.station(rlStation, string(rlWho), "pick")
	return f
}

// station registers id with the capabilities, checked in by occupant unless it
// is empty.
func (f *rlFixture) station(id shared.StationId, occupant string, caps ...shared.Capability) {
	st := station.New(id, shared.NewCapabilitySet(caps...))
	if occupant != "" {
		if err := st.CheckIn(station.OccupantId(occupant)); err != nil {
			panic(err)
		}
	}
	if err := f.stations.Save(f.ctx, st); err != nil {
		panic(err)
	}
}

// signOn records an open session of who at stationId on the unit, as the copy
// would after EquipmentSignedOn.
func (f *rlFixture) signOn(session, unit string, stationId shared.StationId, who station.OccupantId, caps shared.CapabilitySet) {
	f.version[unit]++
	if _, err := f.store.StartSession(f.ctx, ports.EquipmentSessionStart{SessionId: session, UnitId: unit, StationId: string(stationId),
		AssociateId: string(who), Capabilities: caps, StartedAt: epoch.Add(-time.Hour)}); err != nil {
		panic(err)
	}
	f.unitStatus(unit, "IN_USE")
}

func (f *rlFixture) unitStatus(unit, status string) bool {
	f.version[unit]++
	changed, err := f.store.RecordUnitStatus(f.ctx, ports.EquipmentUnitStatus{UnitId: unit, Site: "WH1", Status: status, Version: f.version[unit], At: epoch})
	if err != nil {
		panic(err)
	}
	return changed
}

// signOff ends the session at the instant and returns the end it applied.
func (f *rlFixture) signOff(session, unit string, stationId shared.StationId, who station.OccupantId, at time.Time) ports.EquipmentSessionEnd {
	end := ports.EquipmentSessionEnd{SessionId: session, UnitId: unit, StationId: string(stationId), AssociateId: string(who), EndedAt: at}
	if changed, err := f.store.EndSession(f.ctx, end); err != nil || !changed {
		panic("the sign-off must end the session")
	}
	return end
}

// leased seeds a PICK at WH1 needing the capabilities and leased by the
// station for an hour from the fixture clock.
func (f *rlFixture) leased(id string, stationId shared.StationId, needs ...shared.Capability) *task.Task {
	tk := f.pending(id, needs...)
	held := shared.NewCapabilitySet(append([]shared.Capability{"pick"}, needs...)...)
	if err := tk.Claim(stationId, held, f.clock.Now(), time.Hour); err != nil {
		panic(err)
	}
	if err := f.tasks.Save(f.ctx, tk); err != nil {
		panic(err)
	}
	return tk
}

func (f *rlFixture) pending(id string, needs ...shared.Capability) *task.Task {
	tk := task.New(shared.TaskId(id), task.Pick, shared.NewCPT(epoch.Add(time.Hour)), shared.OrderRef("o-"+id),
		shared.NewCapabilitySet(append([]shared.Capability{"pick"}, needs...)...), false, false)
	plan, err := task.NewPickPlan("SKU-1", 1, "EACH", "WH1", "WH1-A-01-01-01-06-01")
	if err != nil {
		panic(err)
	}
	tk = tk.WithPickPlan(&plan, 0)
	if err := f.tasks.Save(f.ctx, tk); err != nil {
		panic(err)
	}
	return tk
}

// picked records that the planned eaches were all scanned, so Complete is allowed.
func (f *rlFixture) picked(id string) {
	tk, _ := f.tasks.FindById(f.ctx, shared.TaskId(id))
	tk.WithPickPlan(tk.PickPlan(), 1)
	if err := f.tasks.Save(f.ctx, tk); err != nil {
		panic(err)
	}
}

func (f *rlFixture) task(t tb, id string) *task.Task {
	t.Helper()
	tk, err := f.tasks.FindById(f.ctx, shared.TaskId(id))
	if err != nil || tk == nil {
		t.Fatalf("task %s: %v %v", id, tk, err)
	}
	return tk
}

func (f *rlFixture) wantLeased(t tb, id string) {
	t.Helper()
	if tk := f.task(t, id); tk.Status() != task.Claimed || tk.Lease() == nil {
		t.Fatalf("task %s: status %s lease %v, want it still leased", id, tk.Status(), tk.Lease())
	}
}

func (f *rlFixture) wantReleased(t tb, id string) {
	t.Helper()
	if tk := f.task(t, id); tk.Status() != task.Pending || tk.Lease() != nil {
		t.Fatalf("task %s: status %s lease %v, want Pending with no lease", id, tk.Status(), tk.Lease())
	}
}

func (f *rlFixture) names() []string {
	var out []string
	for _, e := range f.publisher.Events() {
		out = append(out, e.EventName())
	}
	return out
}

func (f *rlFixture) wantNames(t tb, want ...string) {
	t.Helper()
	if got := f.names(); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func (f *rlFixture) released() []shared.TaskLeaseReleased {
	var out []shared.TaskLeaseReleased
	for _, e := range f.publisher.Events() {
		if r, ok := e.(shared.TaskLeaseReleased); ok {
			out = append(out, r)
		}
	}
	return out
}

func (f *rlFixture) run(t tb, trig usecases.LeaseReleaseTrigger) int {
	t.Helper()
	n, err := f.uc.Execute(f.ctx, trig)
	if err != nil {
		t.Fatalf("release: %v", err)
	}
	return n
}

// openBatch forms an OPEN batch of the station over the (already leased) tasks.
func (f *rlFixture) openBatch(t tb, id string, stationId shared.StationId, taskIds ...string) {
	t.Helper()
	members := make([]workbatch.Member, 0, len(taskIds))
	for i, tid := range taskIds {
		members = append(members, workbatch.Member{TaskId: shared.TaskId(tid), Cpt: epoch.Add(time.Hour), FromBin: "WH1-A-01-01-01-06-01", Rank: i + 1})
	}
	b, err := workbatch.Form(shared.BatchId(id), stationId, 8, epoch.Add(time.Hour), members, epoch)
	if err != nil {
		t.Fatalf("form batch: %v", err)
	}
	if err := f.batches.Save(f.ctx, b); err != nil {
		t.Fatalf("save batch: %v", err)
	}
}

var errRL = errors.New("storage down")

// failStations, failGrants, failSessions, failTasks and failPublisher each fail
// the one call the release makes through their port.
type failStations struct{ ports.StationRepo }

func (failStations) FindById(context.Context, shared.StationId) (*station.Station, error) {
	return nil, errRL
}

type failGrants struct{}

func (failGrants) GrantsFor(context.Context, shared.StationId, station.OccupantId, time.Time) (shared.CapabilitySet, error) {
	return nil, errRL
}

type failSessions struct{ ports.EquipmentSessions }

func (failSessions) StationsWithOpenSessionOn(context.Context, string) ([]shared.StationId, error) {
	return nil, errRL
}
func (failSessions) StationOfSession(context.Context, string) (shared.StationId, bool, error) {
	return "", false, errRL
}

type failTasks struct{ ports.TaskRepo }

func (failTasks) FindById(context.Context, shared.TaskId) (*task.Task, error) { return nil, errRL }

type failPublisher struct{}

func (failPublisher) Publish(context.Context, ...shared.DomainEvent) error { return errRL }

// logRecorder keeps every attribute value a logger was handed, raw (a text
// handler would escape a line break and hide it).
type logRecorder struct{ lines []string }

type recordingHandler struct{ rec *logRecorder }

func (h recordingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h recordingHandler) Handle(_ context.Context, r slog.Record) error {
	h.rec.lines = append(h.rec.lines, r.Message)
	r.Attrs(func(a slog.Attr) bool {
		h.rec.lines = append(h.rec.lines, a.Value.String())
		return true
	})
	return nil
}
func (h recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h recordingHandler) WithGroup(string) slog.Handler      { return h }

func newRecordingLogger(rec *logRecorder) *slog.Logger { return slog.New(recordingHandler{rec}) }
