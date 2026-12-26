//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	kafkago "github.com/segmentio/kafka-go"

	inboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
	"github.com/claudioed/fulfillment-execution/internal/domain/workbatch"
)

// The lease release against a real Postgres (ADR 0075): the release shares the
// transaction of the equipment copy apply, publishes through the real outbox
// encoders of both topics, and its row locks behave under concurrency.

const (
	lrStation         = shared.StationId("S-12")
	lrWho             = station.OccupantId("A-100")
	lrUnit            = "unit-rt01"
	lrUnit2           = "unit-rt02"
	typeLeaseReleased = "com.warehouse.wes.fulfillment-execution.task.TaskLeaseReleased"
)

type releaseStack struct {
	*outboxStack
	batches *postgres.WorkBatchRepo
	copy    *equipmentcopy.PostgresStore
	release *usecases.ReleaseLeasesWithoutEquipment
	apply   *usecases.ApplyEquipmentEvent
	events  int
	version map[string]int64
}

func newReleaseStack(t *testing.T) *releaseStack {
	t.Helper()
	s := &releaseStack{outboxStack: newOutboxStack(t), version: map[string]int64{}}
	s.batches = postgres.NewWorkBatchRepo(s.pool)
	s.copy = equipmentcopy.NewPostgresStore(s.pool)
	s.release = &usecases.ReleaseLeasesWithoutEquipment{
		Tasks: s.tasks, Stations: s.stations, Batches: s.batches, Sessions: s.copy, Grants: s.copy,
		Publisher: s.pub, Clock: s.clock, Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn},
	}
	s.apply = &usecases.ApplyEquipmentEvent{
		Processed: postgres.NewProcessedEventsRepo(s.pool), Copy: s.copy, UnitOfWork: s.uow, Release: s.release,
	}
	st := station.New(lrStation, shared.NewCapabilitySet("pick"))
	if err := st.CheckIn(lrWho); err != nil {
		t.Fatal(err)
	}
	if err := s.stations.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	return s
}

func (s *releaseStack) nextEventId() string { s.events++; return fmt.Sprintf("evt-%d", s.events) }

func (s *releaseStack) unitStatus(unit, status string) ports.EquipmentUnitStatus {
	s.version[unit]++
	return ports.EquipmentUnitStatus{UnitId: unit, Site: "WH1", Status: status, Version: s.version[unit], At: s.clock.t}
}

func (s *releaseStack) signOn(t *testing.T, session, unit string, caps ...shared.Capability) {
	t.Helper()
	req := usecases.EquipmentRequest{EventId: s.nextEventId(), Change: usecases.EquipmentSessionStarted, Unit: s.unitStatus(unit, "IN_USE"),
		Start: ports.EquipmentSessionStart{SessionId: session, UnitId: unit, StationId: string(lrStation), AssociateId: string(lrWho),
			Capabilities: shared.NewCapabilitySet(caps...), StartedAt: s.clock.t.Add(-time.Minute)}}
	if err := s.apply.Execute(context.Background(), req); err != nil {
		t.Fatalf("sign-on %s: %v", session, err)
	}
}

func (s *releaseStack) signOffRequest(eventId, session, unit string) usecases.EquipmentRequest {
	return usecases.EquipmentRequest{EventId: eventId, Change: usecases.EquipmentSessionEnded, Unit: s.unitStatus(unit, "AVAILABLE"),
		End: ports.EquipmentSessionEnd{SessionId: session, UnitId: unit, StationId: string(lrStation), AssociateId: string(lrWho), EndedAt: s.clock.t}}
}

func (s *releaseStack) outOfServiceRequest(eventId, unit string) usecases.EquipmentRequest {
	return usecases.EquipmentRequest{EventId: eventId, Change: usecases.EquipmentUnitStatusChanged, Unit: s.unitStatus(unit, "OUT_OF_SERVICE")}
}

// leased saves a PICK at WH1 with its planned eaches already picked (so it can
// be completed) leased by the station for an hour.
func (s *releaseStack) leased(t *testing.T, id string, needs ...shared.Capability) {
	t.Helper()
	tk := task.New(shared.TaskId(id), task.Pick, shared.NewCPT(s.clock.t.Add(time.Hour)), shared.OrderRef("o-"+id),
		shared.NewCapabilitySet(append([]shared.Capability{"pick"}, needs...)...), false, false)
	plan, err := task.NewPickPlan("SKU-1", 1, "EACH", "WH1", "WH1-A-01-01-01-06-01")
	if err != nil {
		t.Fatal(err)
	}
	tk = tk.WithPickPlan(&plan, 1)
	if err := tk.Claim(lrStation, shared.NewCapabilitySet(append([]shared.Capability{"pick"}, needs...)...), s.clock.t, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := s.tasks.Save(context.Background(), tk); err != nil {
		t.Fatal(err)
	}
}

func (s *releaseStack) taskState(t *testing.T, id string) *task.Task {
	t.Helper()
	tk, err := postgres.NewTaskRepo(s.pool).FindById(context.Background(), shared.TaskId(id))
	if err != nil || tk == nil {
		t.Fatalf("task %s: %v %v", id, tk, err)
	}
	return tk
}

func (s *releaseStack) rows(t *testing.T, topic, eventType string) int {
	t.Helper()
	return countOutbox(t, s.pool, "topic = '"+topic+"' AND event_type = '"+eventType+"'")
}

func (s *releaseStack) processed(t *testing.T, eventId string) bool {
	t.Helper()
	return countProcessed(t, s.pool, eventId) == 1
}

func countProcessed(t *testing.T, pool *pgxpool.Pool, eventId string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM processed_events WHERE event_id = $1`, eventId).Scan(&n); err != nil {
		t.Fatalf("count processed: %v", err)
	}
	return n
}

// A sign-off releases the task in the very transaction that ends the session:
// the task row, the release facts of BOTH topics and TaskAvailable appear
// together.
func TestLeaseRelease_Postgres_ASignOffReleasesInTheSameTransaction(t *testing.T) {
	s := newReleaseStack(t)
	s.signOn(t, "sess-1", lrUnit, "access:LIFT_HIGH")
	s.leased(t, "t-1", "access:LIFT_HIGH")
	s.leased(t, "t-2")

	if err := s.apply.Execute(context.Background(), s.signOffRequest("off-1", "sess-1", lrUnit)); err != nil {
		t.Fatal(err)
	}
	if tk := s.taskState(t, "t-1"); tk.Status() != task.Pending || tk.Lease() != nil {
		t.Fatalf("t-1: %s %v, want Pending", tk.Status(), tk.Lease())
	}
	if tk := s.taskState(t, "t-2"); tk.Status() != task.Claimed {
		t.Fatalf("t-2 needs nothing and must keep its lease, got %s", tk.Status())
	}
	if n := s.rows(t, outboundkafka.Topic, typeLeaseReleased); n != 1 {
		t.Fatalf("integration TaskLeaseReleased rows = %d, want 1", n)
	}
	if n := s.rows(t, outboundkafka.AnalyticsTopic, typeLeaseReleased); n != 1 {
		t.Fatalf("analytics TaskLeaseReleased rows = %d, want 1", n)
	}
	if n := s.rows(t, outboundkafka.Topic, typeAvailable); n != 1 {
		t.Fatalf("TaskAvailable rows = %d, want 1", n)
	}
	var value []byte
	if err := s.pool.QueryRow(context.Background(), "SELECT value FROM outbox_events WHERE topic = $1 AND event_type = $2", outboundkafka.Topic, typeLeaseReleased).Scan(&value); err != nil {
		t.Fatal(err)
	}
	var ce struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(value, &ce); err != nil {
		t.Fatal(err)
	}
	if ce.Data["task_id"] != "t-1" || ce.Data["task_type"] != "PICK" || ce.Data["station_id"] != string(lrStation) || ce.Data["reason"] != "EQUIPMENT_SIGNED_OFF" {
		t.Fatalf("payload = %v", ce.Data)
	}
}

// A release that fails AFTER its outbox rows were written takes the whole event
// with it: the task keeps its lease, no fact survives, the session is still
// open, and the processed-event mark is not there. The redelivery then applies
// the event once.
func TestLeaseRelease_Postgres_AFailedReleaseRollsBackTheWholeEvent(t *testing.T) {
	s := newReleaseStack(t)
	s.signOn(t, "sess-1", lrUnit, "access:LIFT_HIGH")
	s.leased(t, "t-1", "access:LIFT_HIGH")
	s.release.Publisher = insertThenFail{inner: s.pub}
	off := s.signOffRequest("off-1", "sess-1", lrUnit)

	if err := s.apply.Execute(context.Background(), off); err == nil {
		t.Fatal("the forced failure must fail the apply")
	}
	if tk := s.taskState(t, "t-1"); tk.Status() != task.Claimed || tk.Lease() == nil {
		t.Fatalf("t-1 = %s, want it still leased", tk.Status())
	}
	for _, topic := range []string{outboundkafka.Topic, outboundkafka.AnalyticsTopic} {
		if n := s.rows(t, topic, typeLeaseReleased); n != 0 {
			t.Fatalf("%s kept %d release rows of a rolled-back event", topic, n)
		}
	}
	if open, err := s.copy.StationsWithOpenSessionOn(context.Background(), lrUnit); err != nil || len(open) != 1 {
		t.Fatalf("the sign-off must roll back with the release: open stations = %v %v", open, err)
	}
	if s.processed(t, "off-1") {
		t.Fatal("the processed-event mark must roll back with the release")
	}

	s.release.Publisher = s.pub
	if err := s.apply.Execute(context.Background(), off); err != nil {
		t.Fatalf("the redelivery: %v", err)
	}
	if tk := s.taskState(t, "t-1"); tk.Status() != task.Pending {
		t.Fatalf("t-1 = %s after the redelivery", tk.Status())
	}
	if n := s.rows(t, outboundkafka.Topic, typeLeaseReleased); n != 1 {
		t.Fatalf("release rows after the redelivery = %d, want 1", n)
	}
}

// A redelivered event id, and a second sign-off of the same session under
// another id, release nothing more.
func TestLeaseRelease_Postgres_ARedeliveredSignOffReleasesOnce(t *testing.T) {
	s := newReleaseStack(t)
	s.signOn(t, "sess-1", lrUnit, "access:LIFT_HIGH")
	s.leased(t, "t-1", "access:LIFT_HIGH")
	off := s.signOffRequest("off-1", "sess-1", lrUnit)
	for i := 0; i < 3; i++ {
		if err := s.apply.Execute(context.Background(), off); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.apply.Execute(context.Background(), s.signOffRequest("off-2", "sess-1", lrUnit)); err != nil {
		t.Fatal(err)
	}
	if n := s.rows(t, outboundkafka.Topic, typeLeaseReleased); n != 1 {
		t.Fatalf("release rows = %d, want 1", n)
	}
	if n := s.rows(t, outboundkafka.Topic, typeAvailable); n != 1 {
		t.Fatalf("TaskAvailable rows = %d, want 1", n)
	}
}

// The release and the lease sweep, whoever is first: after a release the sweep
// has nothing to free and says nothing.
func TestLeaseRelease_Postgres_TheSweepFindsNothingAfterARelease(t *testing.T) {
	s := newReleaseStack(t)
	s.signOn(t, "sess-1", lrUnit, "access:LIFT_HIGH")
	s.leased(t, "t-1", "access:LIFT_HIGH")
	if err := s.apply.Execute(context.Background(), s.signOffRequest("off-1", "sess-1", lrUnit)); err != nil {
		t.Fatal(err)
	}
	sweep := &usecases.ExpireLeases{Tasks: s.tasks, Publisher: s.pub, Clock: fixedClock{t: s.clock.t.Add(2 * time.Hour)}, UnitOfWork: s.uow, Batches: s.batches}
	if n, err := sweep.Execute(context.Background()); err != nil || n != 0 {
		t.Fatalf("sweep freed %d (%v), want 0", n, err)
	}
	if n := s.rows(t, outboundkafka.AnalyticsTopic, "com.warehouse.wes.fulfillment-execution.task.LeaseExpired"); n != 0 {
		t.Fatalf("LeaseExpired rows = %d, want 0", n)
	}
}

// Several events release over OVERLAPPING sets of one station's tasks at once
// (a unit out of service, two sign-offs): no deadlock, no error, and every task
// is released exactly once. The locks are taken in ascending id order.
func TestLeaseRelease_Postgres_ConcurrentReleasesOverOverlappingSetsReleaseEachTaskOnce(t *testing.T) {
	const tasksPerRound, rounds = 12, 6
	for round := 0; round < rounds; round++ {
		s := newReleaseStack(t)
		s.signOn(t, "sess-a", lrUnit, "access:LIFT_HIGH")
		s.signOn(t, "sess-b", lrUnit2, "access:LIFT_HIGH")
		for i := 0; i < tasksPerRound; i++ {
			s.leased(t, fmt.Sprintf("t-%02d", i), "access:LIFT_HIGH")
		}
		events := []usecases.EquipmentRequest{
			s.signOffRequest("off-a", "sess-a", lrUnit),
			s.signOffRequest("off-b", "sess-b", lrUnit2),
			s.outOfServiceRequest("oos-a", lrUnit),
			s.outOfServiceRequest("oos-b", lrUnit2),
		}
		start := make(chan struct{})
		errs := make(chan error, len(events))
		var wg sync.WaitGroup
		for _, ev := range events {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs <- s.apply.Execute(context.Background(), ev)
			}()
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
		}
		for i := 0; i < tasksPerRound; i++ {
			if tk := s.taskState(t, fmt.Sprintf("t-%02d", i)); tk.Status() != task.Pending {
				t.Fatalf("round %d: t-%02d is %s, want Pending", round, i, tk.Status())
			}
		}
		if n := s.rows(t, outboundkafka.Topic, typeLeaseReleased); n != tasksPerRound {
			t.Fatalf("round %d: release rows = %d, want exactly one per task (%d)", round, n, tasksPerRound)
		}
		if n := s.rows(t, outboundkafka.Topic, typeAvailable); n != tasksPerRound {
			t.Fatalf("round %d: TaskAvailable rows = %d, want %d", round, n, tasksPerRound)
		}
	}
}

// A completion racing a release: whoever commits first wins. A completed task
// is never released, and a released task answers the completion not-claimed;
// both facts never exist for one task.
func TestLeaseRelease_Postgres_ACompletionRacingAReleaseHasOneWinner(t *testing.T) {
	const rounds = 15
	completedRounds, releasedRounds := 0, 0
	for round := 0; round < rounds; round++ {
		s := newReleaseStack(t)
		s.signOn(t, "sess-1", lrUnit, "access:LIFT_HIGH")
		s.leased(t, "t-1", "access:LIFT_HIGH")
		complete := &usecases.CompleteTask{Tasks: s.tasks, Publisher: s.pub, Clock: s.clock, UnitOfWork: s.uow}
		start := make(chan struct{})
		var wg sync.WaitGroup
		var completeErr, releaseErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			completeErr = complete.Execute(context.Background(), "t-1", lrStation)
		}()
		go func() {
			defer wg.Done()
			<-start
			releaseErr = s.apply.Execute(context.Background(), s.signOffRequest("off-1", "sess-1", lrUnit))
		}()
		close(start)
		wg.Wait()
		if releaseErr != nil {
			t.Fatalf("round %d: release: %v", round, releaseErr)
		}
		released := s.rows(t, outboundkafka.Topic, typeLeaseReleased)
		completed := s.rows(t, outboundkafka.Topic, "com.warehouse.wes.fulfillment-execution.task.TaskCompleted")
		switch tk := s.taskState(t, "t-1"); {
		case completeErr == nil && tk.Status() == task.Completed && released == 0 && completed == 1:
			completedRounds++
		case completeErr != nil && tk.Status() == task.Pending && released == 1 && completed == 0:
			if !errors.Is(completeErr, task.ErrNotClaimed) {
				t.Fatalf("round %d: the loser of a release answers not-claimed, got %v", round, completeErr)
			}
			releasedRounds++
		default:
			t.Fatalf("round %d: completeErr=%v status=%s released=%d completed=%d: not exactly one winner", round, completeErr, tk.Status(), released, completed)
		}
	}
	t.Logf("completion won %d rounds, release won %d", completedRounds, releasedRounds)
}

// openBatch forms an OPEN batch of the station over the (already leased) tasks,
// first stop first.
func (s *releaseStack) openBatch(t *testing.T, id string, taskIds ...string) {
	t.Helper()
	members := make([]workbatch.Member, 0, len(taskIds))
	for i, tid := range taskIds {
		members = append(members, workbatch.Member{TaskId: shared.TaskId(tid), Cpt: s.clock.t.Add(time.Hour), FromBin: "WH1-A-01-01-01-06-01", Rank: i + 1})
	}
	b, err := workbatch.Form(shared.BatchId(id), lrStation, 8, s.clock.t.Add(time.Hour), members, s.clock.t)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.batches.Save(context.Background(), b); err != nil {
		t.Fatal(err)
	}
}

// Releasing one member of a work batch detaches it and leaves the batch open
// with the members that keep their lease; the batch is abandoned, with its fact
// on both topics, only when the last open member goes.
func TestLeaseRelease_Postgres_ABatchKeepsItsOtherMembersUntilTheLastOneGoes(t *testing.T) {
	const typeAbandoned = "com.warehouse.wes.fulfillment-execution.workbatch.WorkBatchAbandoned"
	s := newReleaseStack(t)
	s.signOn(t, "sess-1", lrUnit, "access:LIFT_HIGH")
	s.leased(t, "t-1", "access:LIFT_HIGH")
	s.leased(t, "t-2") // needs nothing: keeps its lease
	s.openBatch(t, "b-1", "t-1", "t-2")

	if err := s.apply.Execute(context.Background(), s.signOffRequest("off-1", "sess-1", lrUnit)); err != nil {
		t.Fatal(err)
	}
	open, err := s.batches.FindOpenByStation(context.Background(), lrStation)
	if err != nil || open == nil {
		t.Fatalf("the batch must stay open for the member that kept its lease: %v %v", open, err)
	}
	states := map[shared.TaskId]workbatch.MemberState{}
	for _, m := range open.Members() {
		states[m.TaskId] = m.State
	}
	if states["t-1"] != workbatch.MemberDetached || states["t-2"] != workbatch.MemberOpen {
		t.Fatalf("member states = %v, want t-1 detached and t-2 open", states)
	}
	if n := s.rows(t, outboundkafka.Topic, typeAbandoned); n != 0 {
		t.Fatalf("WorkBatchAbandoned rows = %d, want 0 while a member is open", n)
	}
}

func TestLeaseRelease_Postgres_ABatchWhoseLastOpenMemberIsReleasedIsAbandoned(t *testing.T) {
	const typeAbandoned = "com.warehouse.wes.fulfillment-execution.workbatch.WorkBatchAbandoned"
	s := newReleaseStack(t)
	s.signOn(t, "sess-1", lrUnit, "access:LIFT_HIGH")
	s.leased(t, "t-1", "access:LIFT_HIGH")
	s.leased(t, "t-2", "access:LIFT_HIGH")
	s.openBatch(t, "b-1", "t-1", "t-2")

	if err := s.apply.Execute(context.Background(), s.signOffRequest("off-1", "sess-1", lrUnit)); err != nil {
		t.Fatal(err)
	}
	if open, err := s.batches.FindOpenByStation(context.Background(), lrStation); err != nil || open != nil {
		t.Fatalf("the station must not stay blocked by an open batch: %v %v", open, err)
	}
	for _, topic := range []string{outboundkafka.Topic, outboundkafka.AnalyticsTopic} {
		if n := s.rows(t, topic, typeAbandoned); n != 1 {
			t.Fatalf("%s WorkBatchAbandoned rows = %d, want 1", topic, n)
		}
	}
}

// hookTasks runs afterLock once the row lock of a task is held.
type lockHook struct {
	ports.TaskRepo
	afterLock func(id shared.TaskId, err error) error
}

func (h lockHook) FindById(ctx context.Context, id shared.TaskId) (*task.Task, error) {
	tk, err := h.TaskRepo.FindById(ctx, id)
	if h.afterLock != nil {
		err = h.afterLock(id, err)
	}
	return tk, err
}

// oneMessage is a consumer reader that hands out one message and commits it.
type oneMessage struct {
	msg       kafkago.Message
	once      sync.Once
	committed chan struct{}
}

func (r *oneMessage) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	delivered := false
	r.once.Do(func() { delivered = true })
	if delivered {
		return r.msg, nil
	}
	<-ctx.Done()
	return kafkago.Message{}, ctx.Err()
}

func (r *oneMessage) CommitMessages(context.Context, ...kafkago.Message) error {
	close(r.committed)
	return nil
}

// signOffMessage is the CloudEvent equipment-management publishes for a sign-off.
func (s *releaseStack) signOffMessage(t *testing.T, eventId, session, unit string, version int) kafkago.Message {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"specversion": cloudevents.SpecVersion, "id": eventId, "source": "/warehouse/equipment-management",
		"type": inboundkafka.TypeEquipmentSignedOff, "subject": unit, "time": s.clock.t.Format(time.RFC3339Nano),
		"datacontenttype": cloudevents.DataContentType, "dataschema": "urn:warehouse:equipment-management:events:EquipmentSignedOff:v1",
		"data": map[string]any{
			"session_id": session, "unit_id": unit, "site": "WH1", "unit_code": unit, "type_code": "reach-truck",
			"associate_id": string(lrWho), "station_id": string(lrStation), "ended_at": s.clock.t.Format(time.RFC3339Nano),
			"reason_code": "OPERATOR", "unit_status": "AVAILABLE", "version": version,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return kafkago.Message{Topic: inboundkafka.EquipmentTopic, Value: raw}
}

// runConsumer drives one message through the REAL consumer loop and returns once
// it was committed, the way a failing apply is retried until it applies.
func runConsumer(t *testing.T, apply *usecases.ApplyEquipmentEvent, msg kafkago.Message) {
	t.Helper()
	reader := &oneMessage{msg: msg, committed: make(chan struct{})}
	consumer := inboundkafka.NewEquipmentConsumerFromReader(reader, inboundkafka.EquipmentTopic, apply, nil).WithRetryIntervals(5*time.Millisecond, 20*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = consumer.Run(ctx) }()
	select {
	case <-reader.committed:
	case <-time.After(60 * time.Second):
		t.Fatal("the consumer never committed the message: the apply was not retried to success")
	}
	cancel()
	<-done
}

// A release aborted by the database (the deadlock window of ADR 0075) rolls the
// event back and the consumer applies the same message again until it works:
// one release, one fact per topic, the mark present at the end.
func TestLeaseRelease_Postgres_AnAbortedReleaseIsRetriedToSuccessByTheConsumer(t *testing.T) {
	s := newReleaseStack(t)
	s.signOn(t, "sess-1", lrUnit, "access:LIFT_HIGH")
	s.leased(t, "t-1", "access:LIFT_HIGH")
	s.leased(t, "t-2", "access:LIFT_HIGH")
	var mu sync.Mutex
	aborts := 0
	s.release.Tasks = lockHook{TaskRepo: s.tasks, afterLock: func(id shared.TaskId, err error) error {
		mu.Lock()
		defer mu.Unlock()
		if id == "t-2" && aborts < 2 { // the second lock of the release is aborted, twice
			aborts++
			return &pgconn.PgError{Code: "40P01", Message: "deadlock detected"}
		}
		return err
	}}

	runConsumer(t, s.apply, s.signOffMessage(t, "off-1", "sess-1", lrUnit, 5))
	if aborts != 2 {
		t.Fatalf("aborts = %d, want the two forced ones", aborts)
	}
	for _, id := range []string{"t-1", "t-2"} {
		if tk := s.taskState(t, id); tk.Status() != task.Pending {
			t.Fatalf("%s = %s, want Pending after the retries", id, tk.Status())
		}
	}
	if n := s.rows(t, outboundkafka.Topic, typeLeaseReleased); n != 2 {
		t.Fatalf("release rows = %d, want one per task", n)
	}
	if !s.processed(t, "off-1") {
		t.Fatal("the processed-event mark must exist once the retry applied")
	}
}

// The window itself, for real: a release holds one task and wants a second while a
// CompleteTask on the second (whose batch's next member is the first) holds it and wants the first.
// Postgres aborts one of them. The release is retried by the consumer, the
// completion by its client; nothing is half applied, no deadlock error survives
// and the facts match the final states.
func TestLeaseRelease_Postgres_TheDeadlockWindowWithACompletionResolvesBothWays(t *testing.T) {
	s := newReleaseStack(t)
	s.signOn(t, "sess-1", lrUnit, "access:LIFT_HIGH")
	s.leased(t, "t-1", "access:LIFT_HIGH")
	s.leased(t, "t-2", "access:LIFT_HIGH")
	members := []workbatch.Member{
		{TaskId: "t-2", Cpt: s.clock.t.Add(time.Hour), FromBin: "WH1-A-01-01-01-06-01", Rank: 1}, // first stop
		{TaskId: "t-1", Cpt: s.clock.t.Add(time.Hour), FromBin: "WH1-A-01-01-01-06-01", Rank: 2}, // next after t-2
	}
	b, err := workbatch.Form("b-1", lrStation, 8, s.clock.t.Add(time.Hour), members, s.clock.t)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.batches.Save(context.Background(), b); err != nil {
		t.Fatal(err)
	}

	var deadlocks int
	var mu sync.Mutex
	noteDeadlock := func() { mu.Lock(); deadlocks++; mu.Unlock() }
	t1Held := make(chan struct{})
	goOn := make(chan struct{})
	var once, openGate sync.Once
	openTheGate := func() { openGate.Do(func() { close(goOn) }) }
	t.Cleanup(openTheGate) // a failed run must not leave the release blocked on its gate
	s.release.Tasks = lockHook{TaskRepo: s.tasks, afterLock: func(id shared.TaskId, err error) error {
		if isDeadlock(err) {
			noteDeadlock()
		}
		if id == "t-1" && err == nil {
			once.Do(func() { close(t1Held); <-goOn }) // hold t-1 until the completion waits for it
		}
		return err
	}}

	done := make(chan struct{})
	go func() { defer close(done); runConsumer(t, s.apply, s.signOffMessage(t, "off-1", "sess-1", lrUnit, 5)) }()
	<-t1Held

	complete := &usecases.CompleteTask{Tasks: s.tasks, Publisher: s.pub, Clock: s.clock, UnitOfWork: s.uow, Batches: s.batches}
	var completeErr error
	completed := make(chan struct{})
	go func() {
		defer close(completed)
		for attempt := 0; attempt < 6; attempt++ {
			completeErr = complete.Execute(context.Background(), "t-2", lrStation)
			if !isDeadlock(completeErr) {
				return
			}
			noteDeadlock()
		}
	}()
	select { // the completion holds t-2 and waits for t-1, unless it ended early
	case <-completed:
		t.Fatalf("the completion ended before it waited on the release: %v", completeErr)
	case <-lockWaiter(t, s.pool):
	case <-time.After(30 * time.Second):
		t.Fatal("no backend ever waited on a row lock")
	}
	openTheGate() // the release now asks for t-2: the cycle closes

	select {
	case <-completed:
	case <-time.After(60 * time.Second):
		t.Fatal("the completion never finished")
	}
	<-done
	if deadlocks == 0 {
		t.Fatal("the interleaving must make Postgres abort one side (deadlock window of ADR 0075)")
	}
	t.Logf("deadlocks observed and retried: %d, completion answered: %v", deadlocks, completeErr)

	checkWindowOutcome(t, s, completeErr)
}

// checkWindowOutcome holds the final state to one of the two consistent ends.
func checkWindowOutcome(t *testing.T, s *releaseStack, completeErr error) {
	t.Helper()
	t1, t2 := s.taskState(t, "t-1"), s.taskState(t, "t-2")
	released := s.rows(t, outboundkafka.Topic, typeLeaseReleased)
	completedRows := s.rows(t, outboundkafka.Topic, "com.warehouse.wes.fulfillment-execution.task.TaskCompleted")
	if completeErr == nil { // the completion won t-2: it is Completed and only t-1 was released
		if t2.Status() != task.Completed || t1.Status() != task.Pending || released != 1 || completedRows != 1 {
			t.Fatalf("completion won: t-1=%s t-2=%s released=%d completed=%d", t1.Status(), t2.Status(), released, completedRows)
		}
		return
	}
	// the release won both: the completion is told the lease is gone
	if !errors.Is(completeErr, task.ErrNotClaimed) {
		t.Fatalf("completion lost with %v, want not-claimed", completeErr)
	}
	if t1.Status() != task.Pending || t2.Status() != task.Pending || released != 2 || completedRows != 0 {
		t.Fatalf("release won: t-1=%s t-2=%s released=%d completed=%d", t1.Status(), t2.Status(), released, completedRows)
	}
}

// lockWaiter returns a channel closed once some backend waits on a row lock.
func lockWaiter(t *testing.T, pool *pgxpool.Pool) <-chan struct{} {
	t.Helper()
	ready := make(chan struct{})
	go func() {
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			var n int
			if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'`).Scan(&n); err == nil && n > 0 {
				close(ready)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	return ready
}
