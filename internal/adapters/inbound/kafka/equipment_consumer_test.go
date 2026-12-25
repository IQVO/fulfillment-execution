package kafka_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

var equipT = time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)

const equipUnit = "0194f3c2-7b1a-7c3e-8a5d-000000000001"

func equipEvent(id, typ, name string, at time.Time, data map[string]any) []byte {
	return cloudEvent(id, "/warehouse/equipment-management", typ, equipUnit, at, "urn:warehouse:equipment-management:events:"+name+":v1", data)
}

func signOnCE(id, session string, version int, at time.Time) []byte {
	return equipEvent(id, kafka.TypeEquipmentSignedOn, "EquipmentSignedOn", at, map[string]any{
		"session_id": session, "unit_id": equipUnit, "site": "WH1", "unit_code": "RT-01", "type_code": "reach-truck",
		"associate_id": "A-100", "station_id": "S-12", "capabilities": []any{"access:LIFT_HIGH", "equip:reach-truck", "hu:pallet"},
		"started_at": at.Format(time.RFC3339), "licence_checked": false, "inspection_checked": false, "unit_status": "IN_USE", "version": version,
	})
}

func signOffCE(id, session string, version int, at time.Time, status string) []byte {
	return equipEvent(id, kafka.TypeEquipmentSignedOff, "EquipmentSignedOff", at, map[string]any{
		"session_id": session, "unit_id": equipUnit, "site": "WH1", "unit_code": "RT-01", "type_code": "reach-truck",
		"associate_id": "A-100", "station_id": "S-12", "ended_at": at.Format(time.RFC3339), "reason_code": "OPERATOR",
		"unit_status": status, "version": version,
	})
}

func availabilityCE(id string, version int, status string, at time.Time) []byte {
	return equipEvent(id, kafka.TypeEquipmentAvailabilityChanged, "EquipmentAvailabilityChanged", at, map[string]any{
		"unit_id": equipUnit, "site": "WH1", "unit_code": "RT-01", "type_code": "reach-truck", "status": status, "previous_status": "AVAILABLE", "version": version,
	})
}

func holdsNow(t *testing.T, s ports.EquipmentGrants, at time.Time) shared.CapabilitySet {
	t.Helper()
	got, err := s.GrantsFor(context.Background(), "S-12", station.OccupantId("A-100"), at)
	if err != nil {
		t.Fatalf("grants: %v", err)
	}
	return got
}

// flakyEquipmentCopy fails the first failN writes of any kind, then delegates.
type flakyEquipmentCopy struct {
	*equipmentcopy.MemoryStore
	mu    sync.Mutex
	failN int
	calls int
}

func (f *flakyEquipmentCopy) trip() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.failN > 0 {
		f.failN--
		return true
	}
	return false
}

func (f *flakyEquipmentCopy) StartSession(ctx context.Context, r ports.EquipmentSessionStart) (bool, error) {
	if f.trip() {
		return false, errors.New("fake: database unavailable")
	}
	return f.MemoryStore.StartSession(ctx, r)
}

func newEquipmentConsumer(r *fakeFetchReader, cp ports.EquipmentCopy) *kafka.EquipmentConsumer {
	apply := &usecases.ApplyEquipmentEvent{Processed: memory.NewProcessedEventsRepo(), Copy: cp}
	return kafka.NewEquipmentConsumerFromReader(r, kafka.EquipmentTopic, apply, slog.New(slog.NewTextHandler(io.Discard, nil))).
		WithRetryIntervals(time.Millisecond, 5*time.Millisecond)
}

func runEquipmentUntilCommitted(t *testing.T, c *kafka.EquipmentConsumer, r *fakeFetchReader, want int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for len(r.commits()) < want {
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("committed %v, want %d commits", r.commits(), want)
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v", err)
	}
}

func TestEquipmentConsumer_AppliesEveryAppliedTypeAndCommits(t *testing.T) {
	store := equipmentcopy.NewMemoryStore()
	r := &fakeFetchReader{msgs: []kafkago.Message{
		msgAt(0, signOnCE("ce-1", "sess-1", 3, equipT.Add(time.Minute))),
		msgAt(1, availabilityCE("ce-2", 3, "IN_USE", equipT.Add(time.Minute))),
		msgAt(2, signOffCE("ce-3", "sess-1", 4, equipT.Add(time.Hour), "AVAILABLE")),
		msgAt(3, availabilityCE("ce-4", 4, "AVAILABLE", equipT.Add(time.Hour))),
	}}
	runEquipmentUntilCommitted(t, newEquipmentConsumer(r, store), r, 4)

	if got := holdsNow(t, store, equipT.Add(30*time.Minute)); len(got) != 3 || !got.Contains("access:LIFT_HIGH") {
		t.Fatalf("inside the session the occupant holds %v, want the 3 capabilities as published", got)
	}
	if got := holdsNow(t, store, equipT.Add(2*time.Hour)); len(got) != 0 {
		t.Fatalf("after the sign-off the occupant holds %v, want nothing", got)
	}
	if st, v, ok, _ := store.UnitStatusOf(context.Background(), equipUnit); !ok || st != "AVAILABLE" || v != 4 {
		t.Fatalf("unit = %q v%d ok=%v", st, v, ok)
	}
}

// A person signing on to the same unit tomorrow is a NEW session id and must
// not be absorbed as a replay of yesterday's.
func TestEquipmentConsumer_TomorrowsSignOnIsANewSession(t *testing.T) {
	store := equipmentcopy.NewMemoryStore()
	tomorrow := equipT.Add(24 * time.Hour)
	r := &fakeFetchReader{msgs: []kafkago.Message{
		msgAt(0, signOnCE("ce-1", "sess-1", 3, equipT)),
		msgAt(1, signOffCE("ce-2", "sess-1", 4, equipT.Add(time.Hour), "AVAILABLE")),
		msgAt(2, signOnCE("ce-3", "sess-2", 5, tomorrow)),
	}}
	runEquipmentUntilCommitted(t, newEquipmentConsumer(r, store), r, 3)
	if got := holdsNow(t, store, tomorrow.Add(time.Minute)); len(got) != 3 {
		t.Fatalf("tomorrow's session holds %v, want the 3 capabilities", got)
	}
	if got := holdsNow(t, store, equipT.Add(12*time.Hour)); len(got) != 0 {
		t.Fatalf("between the sessions the occupant holds %v, want nothing", got)
	}
}

func TestEquipmentConsumer_AStaleStatusIsIgnored(t *testing.T) {
	store := equipmentcopy.NewMemoryStore()
	r := &fakeFetchReader{msgs: []kafkago.Message{
		msgAt(0, signOnCE("ce-1", "sess-1", 3, equipT)),
		msgAt(1, availabilityCE("ce-oos", 6, "OUT_OF_SERVICE", equipT.Add(time.Minute))),
		msgAt(2, availabilityCE("ce-old", 3, "IN_USE", equipT)), // a parked event re-armed late
	}}
	runEquipmentUntilCommitted(t, newEquipmentConsumer(r, store), r, 3)
	if st, v, _, _ := store.UnitStatusOf(context.Background(), equipUnit); st != "OUT_OF_SERVICE" || v != 6 {
		t.Fatalf("unit = %q v%d: a stale status overwrote the copy", st, v)
	}
	if got := holdsNow(t, store, equipT.Add(time.Hour)); len(got) != 0 {
		t.Fatalf("an out of service unit grants %v", got)
	}
}

func TestEquipmentConsumer_OtherTypesIgnoredAndCommitted(t *testing.T) {
	store := equipmentcopy.NewMemoryStore()
	r := &fakeFetchReader{msgs: []kafkago.Message{
		msgAt(7, equipEvent("ce-t", "com.warehouse.wms.equipment-management.equipmenttype.EquipmentTypeDefined", "EquipmentTypeDefined", equipT,
			map[string]any{"type_code": "reach-truck", "capabilities": []any{"access:LIFT_HIGH"}, "version": 1})),
		msgAt(8, equipEvent("ce-r", "com.warehouse.wms.equipment-management.equipmentunit.EquipmentUnitRegistered", "EquipmentUnitRegistered", equipT,
			map[string]any{"unit_id": equipUnit, "site": "WH1", "status": "OUT_OF_SERVICE", "version": 1})),
		msgAt(9, equipEvent("ce-i", "com.warehouse.wms.equipment-management.inspection.PreUseInspectionRecorded", "PreUseInspectionRecorded", equipT,
			map[string]any{"unit_id": equipUnit, "unit_status": "OUT_OF_SERVICE", "version": 2})),
	}}
	runEquipmentUntilCommitted(t, newEquipmentConsumer(r, store), r, 3)
	if got := r.commits(); got[0] != 7 || got[2] != 9 {
		t.Fatalf("commits = %v, want the offsets committed past", got)
	}
	if _, _, ok, _ := store.UnitStatusOf(context.Background(), equipUnit); ok {
		t.Fatal("an ignored type created a unit row")
	}
}

func TestEquipmentConsumer_InvalidMessagesSkippedAndCommitted(t *testing.T) {
	store := equipmentcopy.NewMemoryStore()
	bad := func(id string, mutate func(map[string]any)) []byte {
		data := map[string]any{
			"session_id": "sess-9", "unit_id": equipUnit, "site": "WH1", "associate_id": "A-100", "station_id": "S-12",
			"capabilities": []any{"hu:pallet"}, "started_at": equipT.Format(time.RFC3339), "unit_status": "IN_USE", "version": 3,
		}
		mutate(data)
		return equipEvent(id, kafka.TypeEquipmentSignedOn, "EquipmentSignedOn", equipT, data)
	}
	r := &fakeFetchReader{msgs: []kafkago.Message{
		msgAt(0, []byte(`{"unit_id":"u","status":"IN_USE","version":3}`)), // a flat message, not a CloudEvent
		msgAt(1, []byte(`not json`)),
		msgAt(2, bad("ce-nosess", func(d map[string]any) { delete(d, "session_id") })),
		msgAt(3, bad("ce-cap", func(d map[string]any) { d["capabilities"] = []any{"access:lift-high"} })),
		msgAt(4, bad("ce-ver", func(d map[string]any) { d["version"] = 0 })),
		msgAt(5, signOnCE("ce-ok", "sess-1", 3, equipT)),
	}}
	runEquipmentUntilCommitted(t, newEquipmentConsumer(r, store), r, 6)
	if got := holdsNow(t, store, equipT.Add(time.Minute)); len(got) != 3 {
		t.Fatalf("holds %v; only the valid message may reach the copy, and it must still be applied", got)
	}
}

// A redelivery (the same CloudEvents id, e.g. after a lost commit) has no
// second effect.
func TestEquipmentConsumer_RedeliveredIdIsDeduplicated(t *testing.T) {
	cp := &flakyEquipmentCopy{MemoryStore: equipmentcopy.NewMemoryStore()}
	msg := signOnCE("ce-dup", "sess-1", 3, equipT)
	r := &fakeFetchReader{msgs: []kafkago.Message{msgAt(0, msg), msgAt(1, msg)}}
	runEquipmentUntilCommitted(t, newEquipmentConsumer(r, cp), r, 2)
	if cp.calls != 1 {
		t.Fatalf("the session was written %d times, want 1", cp.calls)
	}
}

// A transient failure is retried on the SAME message and the offset is
// committed exactly once, after the success.
func TestEquipmentConsumer_TransientFailureRetriedThenCommittedOnce(t *testing.T) {
	cp := &flakyEquipmentCopy{MemoryStore: equipmentcopy.NewMemoryStore(), failN: 2}
	r := &fakeFetchReader{fetchErrs: 1, msgs: []kafkago.Message{msgAt(0, signOnCE("ce-flaky", "sess-1", 3, equipT))}}
	c := newEquipmentConsumer(r, cp)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for len(r.commits()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // give a buggy loop the chance to commit twice
	cancel()
	<-done
	if got := r.commits(); len(got) != 1 || got[0] != 0 {
		t.Fatalf("commits = %v, want exactly one commit of offset 0", got)
	}
	cp.mu.Lock()
	calls := cp.calls
	cp.mu.Unlock()
	if calls != 3 {
		t.Fatalf("write attempts = %d, want 3 (2 failures + 1 success)", calls)
	}
	if got := holdsNow(t, cp, equipT.Add(time.Minute)); len(got) != 3 {
		t.Fatalf("holds %v; want the retried sign-on", got)
	}
}

// Stopping the consumer while a message keeps failing must NOT commit it.
func TestEquipmentConsumer_StopDuringRetryDoesNotCommit(t *testing.T) {
	cp := &flakyEquipmentCopy{MemoryStore: equipmentcopy.NewMemoryStore(), failN: 1 << 30}
	r := &fakeFetchReader{msgs: []kafkago.Message{msgAt(0, signOnCE("ce-down", "sess-1", 3, equipT))}}
	c := newEquipmentConsumer(r, cp)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	time.Sleep(50 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v", err)
	}
	if got := r.commits(); len(got) != 0 {
		t.Fatalf("commits = %v, a failing message must never be committed", got)
	}
}

func TestNewEquipmentConsumer_RequiresGroup(t *testing.T) {
	if _, err := kafka.NewEquipmentConsumer([]string{"broker:9092"}, kafka.EquipmentTopic, "", nil, nil); err == nil {
		t.Fatal("an empty consumer group must be rejected")
	}
	c, err := kafka.NewEquipmentConsumer([]string{"broker:9092"}, kafka.EquipmentTopic, "group-under-test", nil, nil)
	if err != nil {
		t.Fatalf("NewEquipmentConsumer: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// The spec pins no capability pattern any more: the consumer validates the
// grammar itself. A sign-on still spelling an access class the old way
// (access:lift-high) is an invalid message: skipped with a WARN, committed
// past, nothing stored, and the next valid message is applied.
func TestEquipmentConsumer_ALowerCaseAccessCapabilityIsSkippedAsInvalid(t *testing.T) {
	store := equipmentcopy.NewMemoryStore()
	old := equipEvent("ce-old", kafka.TypeEquipmentSignedOn, "EquipmentSignedOn", equipT, map[string]any{
		"session_id": "sess-old", "unit_id": equipUnit, "site": "WH1", "associate_id": "A-100", "station_id": "S-12",
		"capabilities": []any{"access:lift-high", "hu:pallet"}, "started_at": equipT.Format(time.RFC3339), "unit_status": "IN_USE", "version": 3,
	})
	r := &fakeFetchReader{msgs: []kafkago.Message{msgAt(0, old), msgAt(1, signOnCE("ce-ok", "sess-1", 4, equipT.Add(time.Minute)))}}
	runEquipmentUntilCommitted(t, newEquipmentConsumer(r, store), r, 2)
	if st, v, ok, _ := store.UnitStatusOf(context.Background(), equipUnit); !ok || v != 4 || st != "IN_USE" {
		t.Fatalf("unit = %q v%d ok=%v; the invalid message must change nothing (version 3 never stored)", st, v, ok)
	}
	if got := holdsNow(t, store, equipT.Add(30*time.Second)); len(got) != 0 {
		t.Fatalf("holds %v before the valid session started: the skipped message leaked a session", got)
	}
	if got := holdsNow(t, store, equipT.Add(2*time.Minute)); len(got) != 3 || !got.Contains("access:LIFT_HIGH") {
		t.Fatalf("holds %v, want the valid message applied", got)
	}
}
