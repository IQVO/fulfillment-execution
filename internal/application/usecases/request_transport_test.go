package usecases_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

const (
	asrsSlot    = "WH1-AUTO-ASRS-ASRS1-02-14-S3"
	asrsLogical = "WH1-AUTO-ASRS-ASRS1-00-00-S"
	fwdBin      = "WH1-FWD-AMB-A01-01-01-A"
	// replDest is what the producer names as a REPLENISH destination (a handoff
	// MFC resolves), never the pick-face bin code.
	replDest = "FWD1"
)

// scopedCommands wraps the memory outbox and records whether Enqueue ran
// inside a unit-of-work scope (rule 1: enqueue inside the task-mutating UoW).
type scopedCommands struct {
	*memory.TransportCommands
	enqueuedInScope []bool
}

func (s *scopedCommands) Enqueue(ctx context.Context, cmd ports.TransportCommand) error {
	s.enqueuedInScope = append(s.enqueuedInScope, inScope(ctx))
	return s.TransportCommands.Enqueue(ctx, cmd)
}

type transportFixture struct {
	tasks     *memory.TaskRepo
	commands  *scopedCommands
	publisher *events.BufferedPublisher
	clock     *memory.FixedClock
	kicker    *memory.Kicker
	uow       *recordingUnitOfWork
	apply     *usecases.ApplyWorkReleased
	complete  *usecases.CompleteTask
	create    *usecases.CreateTask
}

func newTransportFixture(mode usecases.TransportMode) *transportFixture {
	f := &transportFixture{
		tasks:     memory.NewTaskRepo(),
		commands:  &scopedCommands{TransportCommands: memory.NewTransportCommands()},
		publisher: events.NewBufferedPublisher(),
		clock:     memory.NewFixedClock(atomicEpoch),
		kicker:    memory.NewKicker(),
		uow:       &recordingUnitOfWork{},
	}
	rt := &usecases.RequestTransport{Commands: f.commands, Kicker: f.kicker,
		Config: usecases.TransportConfig{Mode: mode, Retry: usecases.DefaultTransportRetryConfig()}}
	f.create = &usecases.CreateTask{Tasks: f.tasks, Publisher: f.publisher, Clock: f.clock, NewId: fixedTaskId("rep"), UnitOfWork: f.uow, Transport: rt}
	f.apply = &usecases.ApplyWorkReleased{CreateTask: f.create, Processed: memory.NewProcessedEventsRepo(), Catalogue: replenishCatalogue(), UnitOfWork: f.uow}
	f.complete = &usecases.CompleteTask{Tasks: f.tasks, Publisher: f.publisher, Clock: f.clock, UnitOfWork: f.uow, Transport: rt}
	return f
}

func asrsMove(t *testing.T, priority string) *task.ReplenishmentMove {
	t.Helper()
	m, err := task.NewReplenishmentMove("req-9", "SKU-1", asrsSlot, fwdBin, 24, priority)
	if err != nil {
		t.Fatalf("NewReplenishmentMove: %v", err)
	}
	return &m
}

func (f *transportFixture) release(t *testing.T, req usecases.WorkReleasedRequest) *task.Task {
	t.Helper()
	if err := f.apply.Execute(context.Background(), req); err != nil {
		t.Fatalf("apply: %v", err)
	}
	all, _ := f.tasks.FindByOrderRef(context.Background(), shared.OrderRef(req.WorkUnitId))
	if len(all) != 1 {
		t.Fatalf("expected one task for %s, got %d", req.WorkUnitId, len(all))
	}
	return all[0]
}

func publishedNames(p *events.BufferedPublisher) []string {
	var out []string
	for _, e := range p.Events() {
		out = append(out, e.EventName())
	}
	return out
}

func replReq(id string, move *task.ReplenishmentMove, in usecases.TransportInput) usecases.WorkReleasedRequest {
	r := replenishRequest(id, move)
	r.Transport = in
	return r
}

// Rule 1 (D2): MODE=off is byte-identical to today — pinned. A mutant that
// removes the mode check in RequestTransport.Prepare must die here.
func TestRequestTransport_OffModeChangesNothing(t *testing.T) {
	for _, mode := range []usecases.TransportMode{usecases.TransportModeOff, ""} {
		f := newTransportFixture(mode)
		tk := f.release(t, replReq("evt-1", asrsMove(t, "NORMAL"), usecases.TransportInput{ContainerID: "TOTE-1", Destination: replDest}))
		if tk.Status() != task.Pending {
			t.Fatalf("mode %q: status must stay Pending, got %s", mode, tk.Status())
		}
		if tr := tk.Transport(); tr != (task.Transport{State: task.TransportNone}) {
			t.Fatalf("mode %q: transport must be untouched, got %+v", mode, tr)
		}
		if n := len(f.commands.All()); n != 0 || f.kicker.Count() != 0 {
			t.Fatalf("mode %q: no command and no kick, got %d / %d", mode, n, f.kicker.Count())
		}
		if got := publishedNames(f.publisher); len(got) != 2 || got[0] != "TaskCreated" || got[1] != "TaskAvailable" {
			t.Fatalf("mode %q: events must be today's TaskCreated, TaskAvailable, got %v", mode, got)
		}
	}
}

// Rule 1: the first enqueue — one command, the exact request, in the
// task-mutating unit of work, the task waiting for its container.
func TestRequestTransport_FirstEnqueueReplenishFromAsrs(t *testing.T) {
	f := newTransportFixture(usecases.TransportModeHTTP)
	tk := f.release(t, replReq("evt-1", asrsMove(t, "NORMAL"), usecases.TransportInput{ContainerID: "TOTE-1", Destination: replDest}))

	cmds := f.commands.All()
	if len(cmds) != 1 {
		t.Fatalf("exactly one command expected, got %d", len(cmds))
	}
	assertReplenishCommand(t, cmds[0])
	if tk.Status() != task.AwaitingContainer || tk.Transport().State != task.TransportRequested || tk.Transport().Attempt != 1 {
		t.Fatalf("task must wait for its container: %s %+v", tk.Status(), tk.Transport())
	}
	if len(f.commands.enqueuedInScope) != 1 || !f.commands.enqueuedInScope[0] {
		t.Fatalf("Enqueue must run inside the unit of work, got %v", f.commands.enqueuedInScope)
	}
	if got := publishedNames(f.publisher); len(got) != 1 || got[0] != "TaskCreated" {
		t.Fatalf("an awaiting task is not in the pool: TaskCreated only, got %v", got)
	}
	if f.kicker.Count() != 1 {
		t.Fatalf("one after-commit kick expected, got %d", f.kicker.Count())
	}
}

func TestRequestTransport_PriorityUrgentFromRequestOrMissedCPT(t *testing.T) {
	f := newTransportFixture(usecases.TransportModeHTTP)
	f.release(t, replReq("evt-1", asrsMove(t, "URGENT"), usecases.TransportInput{ContainerID: "TOTE-1", Destination: replDest}))
	if got := firstCommand(t, f).Payload.Priority; got != "URGENT" {
		t.Fatalf("an URGENT replenishment request is URGENT, got %s", got)
	}
	f2 := newTransportFixture(usecases.TransportModeHTTP)
	req := replReq("evt-2", asrsMove(t, "NORMAL"), usecases.TransportInput{ContainerID: "TOTE-1", Destination: replDest})
	req.CPT = atomicEpoch.Add(-time.Minute)
	f2.release(t, req)
	if got := firstCommand(t, f2).Payload.Priority; got != "URGENT" {
		t.Fatalf("a missed CPT is URGENT, got %s", got)
	}
}

func TestRequestTransport_NotEngagedWithoutContainerOrAsrsSlot(t *testing.T) {
	f := newTransportFixture(usecases.TransportModeHTTP)
	tk := f.release(t, replReq("evt-1", asrsMove(t, "NORMAL"), usecases.TransportInput{}))
	if tk.Status() != task.Pending || len(f.commands.All()) != 0 {
		t.Fatalf("no container id: the task behaves as today (Q6), got %s / %d commands", tk.Status(), len(f.commands.All()))
	}
	plain := replenishmentMove(t, "NORMAL") // from_bin is a reserve rack, not an AS/RS slot
	req := replenishRequest("evt-2", plain)
	req.WorkUnitId = "replenish-req-10"
	req.Transport = usecases.TransportInput{ContainerID: "TOTE-1", Destination: replDest}
	tk = f.release(t, req)
	if tk.Status() != task.Pending || len(f.commands.All()) != 0 {
		t.Fatalf("a non-AS/RS from_bin never engages, got %s / %d commands", tk.Status(), len(f.commands.All()))
	}
}

func pickReq(id string, in usecases.TransportInput) usecases.WorkReleasedRequest {
	plan, _ := task.NewPickPlan("SKU-1", 2, "EACH", "WH1", asrsSlot)
	return usecases.WorkReleasedRequest{EventId: id, PathId: "PICK", WorkUnitId: "ORD-1-line-1", Ref: "ORD-1", LineNo: 1,
		CPT: atomicEpoch.Add(time.Hour), Pick: &plan, Transport: in}
}

// Rule 2: GTP PICK -> purpose PICK to the station, then AwaitingContainer.
func TestRequestTransport_GtpPickRequestsPickToStation(t *testing.T) {
	f := newTransportFixture(usecases.TransportModeHTTP)
	tk := f.release(t, pickReq("evt-p1", usecases.TransportInput{ContainerID: "TOTE-7", Station: "ST1"}))
	c := firstCommand(t, f)
	if c.Payload.Purpose != "PICK" || c.Payload.Source != asrsLogical || c.Payload.Destination != "ST1" || c.Payload.ContainerID != "TOTE-7" {
		t.Fatalf("PICK request mismatch: %+v", c.Payload)
	}
	if tk.Status() != task.AwaitingContainer {
		t.Fatalf("a GTP pick waits for ContainerArrivedAtStation, got %s", tk.Status())
	}
	f2 := newTransportFixture(usecases.TransportModeHTTP)
	if tk := f2.release(t, pickReq("evt-p2", usecases.TransportInput{ContainerID: "TOTE-7"})); tk.Status() != task.Pending || len(f2.commands.All()) != 0 {
		t.Fatalf("a pick with no station has nowhere to go: not engaged")
	}
}

// Rule 2: the AS/RS logical location is DERIVED from the slot code.
func TestDeriveTransportRoute_DerivesAsrsLogicalLocation(t *testing.T) {
	cases := []struct {
		bin  string
		want string
		ok   bool
	}{
		{"WH1-AUTO-ASRS-ASRS1-02-14-S3", "WH1-AUTO-ASRS-ASRS1-00-00-S", true},
		{"WH2-AUTO-ASRS-A9-00-00-S", "WH2-AUTO-ASRS-A9-00-00-S", true},
		{"WH1-RSV-AMB-B02-03-02-C", "", false},
		{"WH1-AUTO-ASRS-ASRS1-02-14", "", false},
		{"WH1-AUTO-CONV-ASRS1-02-14-S3", "", false},
		{"WH1-AUTO-ASRS--02-14-S3", "", false},
		{"", "", false},
	}
	for _, c := range cases {
		m, err := task.NewReplenishmentMove("r", "SKU", c.bin, fwdBin, 1, "NORMAL")
		if c.bin == "" || err != nil {
			continue
		}
		tk := task.NewReplenishmentTask("t-x", shared.NewCPT(atomicEpoch.Add(time.Hour)), "o", shared.NewCapabilitySet("replenish"), m)
		route, ok := usecases.DeriveTransportRoute(tk, usecases.TransportInput{Destination: replDest}, atomicEpoch)
		if ok != c.ok || route.Source != c.want {
			t.Errorf("%q: want (%q,%v), got (%q,%v)", c.bin, c.want, c.ok, route.Source, ok)
		}
	}
}

func TestTransportConfig_RefusesUnknownModeAndBadRetryWhenLive(t *testing.T) {
	if err := (usecases.TransportConfig{Mode: "permissive"}).Validate(); err == nil {
		t.Fatal("permissive is not offered on a request edge (D2)")
	}
	if err := (usecases.TransportConfig{Mode: usecases.TransportModeHTTP}).Validate(); err == nil {
		t.Fatal("a live edge with a zero retry policy must be refused")
	}
	if err := (usecases.TransportConfig{Mode: usecases.TransportModeOff}).Validate(); err != nil {
		t.Fatalf("off needs no retry policy: %v", err)
	}
	if err := (usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()}).Validate(); err != nil {
		t.Fatalf("http with defaults is valid: %v", err)
	}
}

// Rule 3 (D4c): completing a goods-to-person pick enqueues the RETURN leg
// as the NEXT attempt's id; off mode enqueues nothing.
func TestRequestTransport_CompletionEnqueuesReturnLeg(t *testing.T) {
	f := newTransportFixture(usecases.TransportModeHTTP)
	tk := f.release(t, pickReq("evt-p1", usecases.TransportInput{ContainerID: "TOTE-7", Station: "ST1"}))
	arriveAndClaim(t, f, tk)

	if err := f.complete.Execute(context.Background(), tk.Id(), "ST1"); err != nil {
		t.Fatalf("complete: %v", err)
	}
	cmds := f.commands.All()
	if len(cmds) != 2 {
		t.Fatalf("PICK request + RETURN request expected, got %d", len(cmds))
	}
	r := cmds[1]
	want := ports.TransportRequest{RequestID: tk.RequestIDFor(2), ContainerID: "TOTE-7", Source: "ST1", Destination: asrsLogical,
		Purpose: "RETURN", Priority: "NORMAL", DueBy: atomicEpoch.Add(time.Hour), IdempotencyKey: tk.RequestIDFor(2)}
	if r.Payload != want || r.ID != want.RequestID {
		t.Fatalf("RETURN command mismatch:\n got %+v\nwant %+v", r.Payload, want)
	}
	saved, _ := f.tasks.FindById(context.Background(), tk.Id())
	if saved.Status() != task.Completed || saved.Transport().Attempt != 2 || saved.Transport().State != task.TransportRequested {
		t.Fatalf("the completed task carries the return leg: %s %+v", saved.Status(), saved.Transport())
	}
	if f.kicker.Count() != 2 {
		t.Fatalf("one kick per enqueue, got %d", f.kicker.Count())
	}
}

func TestRequestTransport_CompletionInOffModeEnqueuesNothing(t *testing.T) {
	f := newTransportFixture(usecases.TransportModeOff)
	tk := f.release(t, pickReq("evt-p1", usecases.TransportInput{ContainerID: "TOTE-7", Station: "ST1"}))
	claimDirect(t, f, tk)
	if err := f.complete.Execute(context.Background(), tk.Id(), "ST1"); err != nil {
		t.Fatalf("complete: %v", err)
	}
	if len(f.commands.All()) != 0 {
		t.Fatalf("off mode: no command at completion")
	}
}

// arriveAndClaim plays the saga to the point the pick can be worked:
// accepted, container arrived, claimed and fully scanned.
func arriveAndClaim(t *testing.T, f *transportFixture, tk *task.Task) {
	t.Helper()
	cur, _ := f.tasks.FindById(context.Background(), tk.Id())
	if err := cur.MarkTransportAccepted("to-1", atomicEpoch); err != nil {
		t.Fatal(err)
	}
	if err := cur.MarkContainerArrived(atomicEpoch); err != nil {
		t.Fatal(err)
	}
	_ = f.tasks.Save(context.Background(), cur)
	claimDirect(t, f, cur)
}

func claimDirect(t *testing.T, f *transportFixture, tk *task.Task) {
	t.Helper()
	cur, _ := f.tasks.FindById(context.Background(), tk.Id())
	if err := cur.Claim("ST1", shared.NewCapabilitySet("pick"), atomicEpoch, time.Hour); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if _, err := cur.ConfirmPickScan("ST1", atomicEpoch, task.ScannedPack{GTIN: "g", SKU: "SKU-1", Level: task.PackLevel(task.PickUnitEach)}, 2); err != nil {
		t.Fatalf("scan: %v", err)
	}
	_ = f.tasks.Save(context.Background(), cur)
}

func firstCommand(t *testing.T, f *transportFixture) ports.TransportCommand {
	t.Helper()
	all := f.commands.All()
	if len(all) == 0 {
		t.Fatalf("expected a command, the outbox is empty")
	}
	return all[0]
}

// Rule 1: the mode gates the RETURN independently of the request — a task
// engaged while the edge was live and completed after it was turned off
// enqueues nothing (a mutant dropping PrepareReturn's mode check dies here).
func TestRequestTransport_ReturnLegIsGatedByModeAtCompletion(t *testing.T) {
	f := newTransportFixture(usecases.TransportModeHTTP)
	tk := f.release(t, pickReq("evt-p1", usecases.TransportInput{ContainerID: "TOTE-7", Station: "ST1"}))
	arriveAndClaim(t, f, tk)
	f.complete.Transport = &usecases.RequestTransport{Commands: f.commands, Kicker: f.kicker,
		Config: usecases.TransportConfig{Mode: usecases.TransportModeOff, Retry: usecases.DefaultTransportRetryConfig()}}
	if err := f.complete.Execute(context.Background(), tk.Id(), "ST1"); err != nil {
		t.Fatalf("complete: %v", err)
	}
	if n := len(f.commands.All()); n != 1 {
		t.Fatalf("only the original PICK request exists with the edge off at completion, got %d", n)
	}
}

func assertReplenishCommand(t *testing.T, c ports.TransportCommand) {
	t.Helper()
	want := ports.TransportRequest{
		RequestID: "rep1-attempt-1", ContainerID: "TOTE-1", Source: asrsLogical, Destination: replDest,
		Purpose: "REPLENISH", Priority: "NORMAL", DueBy: atomicEpoch.Add(time.Hour), IdempotencyKey: "rep1-attempt-1",
	}
	if c.Payload != want || c.ID != "rep1-attempt-1" || c.IdempotencyKey != "rep1-attempt-1" ||
		c.Kind != ports.TransportCommandRequest || c.TaskID != "rep1" {
		t.Fatalf("command mismatch:\n got %+v\nwant payload %+v", c, want)
	}
	if !c.NextAttemptAt.Equal(atomicEpoch) || !c.CreatedAt.Equal(atomicEpoch) || c.Attempts != 0 {
		t.Fatalf("the first dispatch is due now, the deadline clock starts now: %+v", c)
	}
}
