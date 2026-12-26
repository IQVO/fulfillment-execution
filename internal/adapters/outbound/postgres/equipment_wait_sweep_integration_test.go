//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// The equipment wait sweep against a real Postgres (ADR 0079): the stamp, the
// report and the outbox rows of both topics commit together, one task is locked
// at a time, and the races the design names resolve with one winner.

const typeWaiting = "com.warehouse.wes.fulfillment-execution.task.TaskWaitingForEquipment"

// ewClock is a clock the test moves.
type ewClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *ewClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *ewClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type waitStack struct {
	*outboxStack
	copy  *equipmentcopy.PostgresStore
	clock *ewClock
	sweep *usecases.SweepEquipmentWaits
}

func newWaitStack(t *testing.T) *waitStack {
	t.Helper()
	s := &waitStack{outboxStack: newOutboxStack(t)}
	s.copy = equipmentcopy.NewPostgresStore(s.pool)
	s.clock = &ewClock{t: s.outboxStack.clock.t}
	s.sweep = &usecases.SweepEquipmentWaits{
		Tasks: s.tasks, Sites: s.copy, Publisher: s.pub, Clock: s.clock, UnitOfWork: s.uow,
		Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn}, Grace: 5 * time.Minute,
	}
	return s
}

var waitNeeds = []shared.Capability{"access:LIFT_HIGH", "hu:pallet"}

// pending saves a Pending PICK at WH1 needing the capabilities.
func (s *waitStack) pending(t *testing.T, id string, needs ...shared.Capability) {
	t.Helper()
	tk := task.New(shared.TaskId(id), task.Pick, shared.NewCPT(s.clock.Now().Add(time.Hour)), shared.OrderRef("o-"+id),
		shared.NewCapabilitySet(append([]shared.Capability{"pick"}, needs...)...), false, false)
	plan, err := task.NewPickPlan("SKU-1", 1, "EACH", "WH1", "WH1-A-01-01-01-06-01")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.tasks.Save(context.Background(), tk.WithPickPlan(&plan, 0)); err != nil {
		t.Fatal(err)
	}
}

func (s *waitStack) run(t *testing.T) int {
	t.Helper()
	n, err := s.sweep.Execute(context.Background())
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	return n
}

func (s *waitStack) waitRows(t *testing.T, topic string) int {
	t.Helper()
	return countOutbox(t, s.pool, "topic = '"+topic+"' AND event_type = '"+typeWaiting+"'")
}

func (s *waitStack) columns(t *testing.T, id string) (since, reported *time.Time) {
	t.Helper()
	if err := s.pool.QueryRow(context.Background(), `SELECT equipment_wait_since, equipment_wait_reported_at FROM tasks WHERE id = $1`, id).Scan(&since, &reported); err != nil {
		t.Fatalf("read the wait columns of %s: %v", id, err)
	}
	return since, reported
}

// signOn records an open session at WH1 in the real copy tables.
func (s *waitStack) signOn(t *testing.T, session, unit string, caps ...shared.Capability) {
	t.Helper()
	ctx := context.Background()
	if _, err := s.copy.RecordUnitStatus(ctx, ports.EquipmentUnitStatus{UnitId: unit, Site: "WH1", Status: "IN_USE", Version: 1, At: s.clock.Now()}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.copy.StartSession(ctx, ports.EquipmentSessionStart{SessionId: session, UnitId: unit, StationId: "S-12", AssociateId: "A-100",
		Capabilities: shared.NewCapabilitySet(caps...), StartedAt: s.clock.Now().Add(-time.Hour)}); err != nil {
		t.Fatal(err)
	}
}

// First pass notes the wait, the second one reports it in ONE transaction with
// both outbox rows; a third finds the episode reported and writes nothing.
func TestEquipmentWaitSweep_Postgres_ReportsOnceWithTheFactOnBothTopics(t *testing.T) {
	s := newWaitStack(t)
	s.pending(t, "t-1", waitNeeds...)

	if n := s.run(t); n != 0 {
		t.Fatalf("first pass reported %d", n)
	}
	if since, reported := s.columns(t, "t-1"); since == nil || reported != nil {
		t.Fatalf("after the first pass: since=%v reported=%v", since, reported)
	}
	s.clock.advance(5 * time.Minute)
	if n := s.run(t); n != 1 {
		t.Fatalf("second pass reported %d, want 1", n)
	}
	if since, reported := s.columns(t, "t-1"); since == nil || reported == nil {
		t.Fatalf("after the report: since=%v reported=%v", since, reported)
	}
	for _, topic := range []string{outboundkafka.Topic, outboundkafka.AnalyticsTopic} {
		if n := s.waitRows(t, topic); n != 1 {
			t.Fatalf("%s TaskWaitingForEquipment rows = %d, want 1", topic, n)
		}
	}
	var value []byte
	if err := s.pool.QueryRow(context.Background(), "SELECT value FROM outbox_events WHERE topic = $1 AND event_type = $2", outboundkafka.Topic, typeWaiting).Scan(&value); err != nil {
		t.Fatal(err)
	}
	var ce struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(value, &ce); err != nil {
		t.Fatal(err)
	}
	if ce.Data["task_id"] != "t-1" || ce.Data["task_type"] != "PICK" || ce.Data["site_id"] != "WH1" || ce.Data["cpt"] == nil || ce.Data["reported_at"] == nil ||
		fmt.Sprint(ce.Data["missing_capabilities"]) != "[access:LIFT_HIGH hu:pallet]" {
		t.Fatalf("payload = %v", ce.Data)
	}
	s.clock.advance(time.Hour)
	if n := s.run(t); n != 0 || s.waitRows(t, outboundkafka.Topic) != 1 {
		t.Fatalf("a repeated pass must write nothing: reported %d, rows %d", n, s.waitRows(t, outboundkafka.Topic))
	}
}

// Several passes at the very same moment (a redelivered or overlapping sweep):
// the row lock serialises them and the report happens once.
func TestEquipmentWaitSweep_Postgres_ConcurrentPassesReportOnce(t *testing.T) {
	const rounds, passes = 6, 5
	for round := 0; round < rounds; round++ {
		s := newWaitStack(t)
		for i := 0; i < 4; i++ {
			s.pending(t, fmt.Sprintf("t-%d", i), waitNeeds...)
		}
		s.run(t)
		s.clock.advance(5 * time.Minute)
		start, errs := make(chan struct{}), make(chan error, passes)
		var wg sync.WaitGroup
		for p := 0; p < passes; p++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, err := s.sweep.Execute(context.Background())
				errs <- err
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
		for _, topic := range []string{outboundkafka.Topic, outboundkafka.AnalyticsTopic} {
			if n := s.waitRows(t, topic); n != 4 {
				t.Fatalf("round %d: %s rows = %d, want exactly one per task (4)", round, topic, n)
			}
		}
	}
}

// A claim at the same moment as the report: whoever commits first wins. A task
// that ends Claimed carries no wait stamp; a report that was committed first is
// the only report; never two facts and never a claimed task marked waiting.
func TestEquipmentWaitSweep_Postgres_AClaimRacingTheReportHasOneWinner(t *testing.T) {
	const rounds = 25
	claimedFirst, reportedFirst := 0, 0
	for round := 0; round < rounds; round++ {
		s := newWaitStack(t)
		s.pending(t, "t-1", waitNeeds...)
		s.run(t)
		s.clock.advance(5 * time.Minute)
		ctx := context.Background()
		mine, err := s.tasks.FindById(ctx, "t-1")
		if err != nil || mine == nil {
			t.Fatalf("round %d: %v %v", round, mine, err)
		}
		if err := mine.Claim("S-9", shared.NewCapabilitySet("pick", "access:LIFT_HIGH", "hu:pallet"), s.clock.Now(), time.Hour); err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		var won bool
		var claimErr, sweepErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			won, claimErr = s.tasks.SaveClaim(ctx, mine, s.clock.Now())
		}()
		go func() {
			defer wg.Done()
			<-start
			_, sweepErr = s.sweep.Execute(ctx)
		}()
		close(start)
		wg.Wait()
		if claimErr != nil || sweepErr != nil {
			t.Fatalf("round %d: claim %v sweep %v", round, claimErr, sweepErr)
		}
		if !won {
			t.Fatalf("round %d: the task was Pending when both started; the claim must win", round)
		}
		since, reported := s.columns(t, "t-1")
		if since != nil || reported != nil {
			t.Fatalf("round %d: a claimed task still carries the episode: since=%v reported=%v", round, since, reported)
		}
		switch rows := s.waitRows(t, outboundkafka.Topic); rows {
		case 0:
			claimedFirst++
		case 1:
			reportedFirst++
		default:
			t.Fatalf("round %d: %d facts for one task", round, rows)
		}
		if s.waitRows(t, outboundkafka.Topic) != s.waitRows(t, outboundkafka.AnalyticsTopic) {
			t.Fatalf("round %d: the two topics disagree", round)
		}
	}
	t.Logf("claim first: %d, report first: %d", claimedFirst, reportedFirst)
}

// flipSites reads uncovered once and then the real copy: a truck signs on
// between the unlocked read and the locked re-check.
type flipSites struct {
	ports.EquipmentSiteGrants
	mu    sync.Mutex
	calls int
}

func (f *flipSites) GrantsAtSite(ctx context.Context, site string, at time.Time) (shared.CapabilitySet, error) {
	f.mu.Lock()
	f.calls++
	first := f.calls == 1
	f.mu.Unlock()
	if first {
		return shared.CapabilitySet{}, nil
	}
	return f.EquipmentSiteGrants.GrantsAtSite(ctx, site, at)
}

func TestEquipmentWaitSweep_Postgres_ANeedMetBetweenReadAndSaveIsNotReported(t *testing.T) {
	s := newWaitStack(t)
	s.pending(t, "t-1", waitNeeds...)
	s.run(t)
	s.clock.advance(5 * time.Minute)
	s.signOn(t, "sess-1", "unit-1", waitNeeds...)
	s.sweep.Sites = &flipSites{EquipmentSiteGrants: s.copy}
	if n := s.run(t); n != 0 {
		t.Fatalf("reported %d, want 0", n)
	}
	since, reported := s.columns(t, "t-1")
	if since != nil || reported != nil {
		t.Fatalf("a covered task must carry no stamp: since=%v reported=%v", since, reported)
	}
	if n := s.waitRows(t, outboundkafka.Topic); n != 0 {
		t.Fatalf("rows = %d, want 0", n)
	}
}

// A publish that fails after its rows were written rolls the stamp back too, so
// the retry reports once.
func TestEquipmentWaitSweep_Postgres_AFailedPublishRollsTheReportBack(t *testing.T) {
	s := newWaitStack(t)
	s.pending(t, "t-1", waitNeeds...)
	s.run(t)
	s.clock.advance(5 * time.Minute)
	s.sweep.Publisher = insertThenFail{inner: s.pub}
	if _, err := s.sweep.Execute(context.Background()); err == nil {
		t.Fatal("the forced failure must fail the pass")
	}
	if _, reported := s.columns(t, "t-1"); reported != nil {
		t.Fatal("the report stamp must roll back with the failed publish")
	}
	if n := s.waitRows(t, outboundkafka.Topic); n != 0 {
		t.Fatalf("rows = %d, want 0 after the rollback", n)
	}
	s.sweep.Publisher = s.pub
	if n := s.run(t); n != 1 || s.waitRows(t, outboundkafka.Topic) != 1 {
		t.Fatalf("the retry must report once: reported %d, rows %d", n, s.waitRows(t, outboundkafka.Topic))
	}
}

// The bound on a pass and the keyset paging, in real SQL: nine waiting tasks,
// at most three written per pass, two candidates per read, every task reached
// within three passes, none twice.
func TestEquipmentWaitSweep_Postgres_BoundedPassesWorkThroughEveryTask(t *testing.T) {
	s := newWaitStack(t)
	s.sweep.Batch, s.sweep.Page = 3, 2
	for i := 0; i < 9; i++ {
		s.pending(t, fmt.Sprintf("t-%d", i), waitNeeds...)
	}
	for pass := 1; pass <= 3; pass++ {
		s.run(t)
		var noted int
		if err := s.pool.QueryRow(context.Background(), `SELECT count(*) FROM tasks WHERE equipment_wait_since IS NOT NULL`).Scan(&noted); err != nil {
			t.Fatal(err)
		}
		if noted != 3*pass {
			t.Fatalf("after pass %d %d tasks are noted, want %d (a pass writes at most its batch)", pass, noted, 3*pass)
		}
	}
	s.clock.advance(5 * time.Minute)
	total := 0
	for pass := 0; pass < 3; pass++ {
		total += s.run(t)
	}
	if total != 9 || s.waitRows(t, outboundkafka.Topic) != 9 {
		t.Fatalf("reported %d in three passes, rows %d, want 9 and 9", total, s.waitRows(t, outboundkafka.Topic))
	}
}

// Under shadow nothing is stored or published, whatever the pool holds.
func TestEquipmentWaitSweep_Postgres_ShadowWritesNothing(t *testing.T) {
	s := newWaitStack(t)
	s.sweep.Policy.Mode = usecases.EquipmentShadow
	s.pending(t, "t-1", waitNeeds...)
	s.run(t)
	s.clock.advance(time.Hour)
	s.run(t)
	if since, reported := s.columns(t, "t-1"); since != nil || reported != nil {
		t.Fatalf("shadow stamped the task: since=%v reported=%v", since, reported)
	}
	if n := s.waitRows(t, outboundkafka.Topic); n != 0 {
		t.Fatalf("shadow published %d facts", n)
	}
}
