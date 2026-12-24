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
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/layoutcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

var layoutT = time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)

func layoutEvent(id, typ, subject, name string, data map[string]any) []byte {
	data["eventName"] = name
	data["occurredAt"] = layoutT.Format(time.RFC3339)
	return cloudEvent(id, "/warehouse/facility-layout", typ, subject, layoutT, "urn:warehouse:facility-layout:events:"+name+":v1", data)
}

func aisleDeclaredCE(id string, at time.Time, fields map[string]any) []byte {
	d := map[string]any{"aisleId": "WH1-STOR-AMB-A07", "zoneId": "WH1-STOR-AMB", "siteCode": "WH1", "declaredAt": at.Format(time.RFC3339)}
	for k, v := range fields {
		d[k] = v
	}
	return layoutEvent(id, kafka.TypeAisleAccessProfileDeclared, "WH1-STOR-AMB-A07", "AisleAccessProfileDeclared", d)
}

func slotUnitCE(id, unit string, at time.Time) []byte {
	return slotUnitAtCE(id, "WH1-STOR-AMB-A07-03-06-B", unit, at)
}

func slotUnitAtCE(id, code, unit string, at time.Time) []byte {
	return layoutEvent(id, kafka.TypeLocationSlotHandlingUnitDeclared, code, "LocationSlotHandlingUnitDeclared",
		map[string]any{"locationCode": code, "handlingUnit": unit, "declaredAt": at.Format(time.RFC3339)})
}

// flakyLayoutCopy fails the first failN writes of any kind, then delegates.
type flakyLayoutCopy struct {
	*layoutcopy.MemoryStore
	mu    sync.Mutex
	failN int
	calls int
}

func (f *flakyLayoutCopy) trip() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.failN > 0 {
		f.failN--
		return true
	}
	return false
}

func (f *flakyLayoutCopy) ReplaceAisleAccess(ctx context.Context, r ports.AisleAccessRecord) (bool, error) {
	if f.trip() {
		return false, errors.New("fake: database unavailable")
	}
	return f.MemoryStore.ReplaceAisleAccess(ctx, r)
}

func newLayoutConsumer(r *fakeFetchReader, cp ports.LayoutCopy) *kafka.FacilityLayoutConsumer {
	apply := &usecases.ApplyFacilityLayoutEvent{Processed: memory.NewProcessedEventsRepo(), Copy: cp}
	return kafka.NewFacilityLayoutConsumerFromReader(r, kafka.FacilityLayoutTopic, apply, slog.New(slog.NewTextHandler(io.Discard, nil))).
		WithRetryIntervals(time.Millisecond, 5*time.Millisecond)
}

func runLayoutUntilCommitted(t *testing.T, c *kafka.FacilityLayoutConsumer, r *fakeFetchReader, want int) {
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

func TestFacilityLayoutConsumer_AppliesEveryAppliedTypeAndCommits(t *testing.T) {
	store := layoutcopy.NewMemoryStore()
	r := &fakeFetchReader{msgs: []kafkago.Message{
		msgAt(0, aisleDeclaredCE("ce-1", layoutT, map[string]any{"accessClass": "LIFT_LOW", "levelAccess": map[string]any{"06": "LIFT_HIGH"}})),
		msgAt(1, slotUnitCE("ce-2", "PALLET", layoutT)),
		msgAt(2, layoutEvent("ce-3", kafka.TypeLocationSlotRegistered, "WH1-STOR-AMB-A07-03-01-A", "LocationSlotRegistered", map[string]any{
			"locationCode": "WH1-STOR-AMB-A07-03-01-A", "aisleId": "WH1-STOR-AMB-A07", "zoneId": "WH1-STOR-AMB", "locationType": "PalletRack", "role": "Storage", "handlingUnit": "CASE"})),
		msgAt(3, layoutEvent("ce-4", kafka.TypeLocationSlotDecommissioned, "WH1-STOR-AMB-A07-03-01-A", "LocationSlotDecommissioned", map[string]any{"locationCode": "WH1-STOR-AMB-A07-03-01-A"})),
	}}
	runLayoutUntilCommitted(t, newLayoutConsumer(r, store), r, 4)

	ctx := context.Background()
	if p, ok, _ := store.AccessProfileOf(ctx, "WH1-STOR-AMB-A07"); !ok || p.AccessClass != "LIFT_LOW" || p.LevelAccess["06"] != "LIFT_HIGH" {
		t.Fatalf("aisle profile = %+v, %v", p, ok)
	}
	if u, ok, _ := store.HandlingUnitOf(ctx, "WH1-STOR-AMB-A07-03-06-B"); !ok || u != "PALLET" {
		t.Fatalf("slot unit = %q, %v", u, ok)
	}
	if _, ok, _ := store.HandlingUnitOf(ctx, "WH1-STOR-AMB-A07-03-01-A"); ok {
		t.Fatal("a decommissioned slot must leave no row")
	}
}

func TestFacilityLayoutConsumer_ClearedProfileDeletesTheRow(t *testing.T) {
	store := layoutcopy.NewMemoryStore()
	r := &fakeFetchReader{msgs: []kafkago.Message{
		msgAt(0, aisleDeclaredCE("ce-a", layoutT, map[string]any{"accessClass": "VNA"})),
		msgAt(1, aisleDeclaredCE("ce-b", layoutT.Add(time.Minute), nil)),
	}}
	runLayoutUntilCommitted(t, newLayoutConsumer(r, store), r, 2)
	if _, ok, _ := store.AccessProfileOf(context.Background(), "WH1-STOR-AMB-A07"); ok {
		t.Fatal("a declaration with neither field must delete the row")
	}
}

func TestFacilityLayoutConsumer_StaleOccurrenceIgnored(t *testing.T) {
	store := layoutcopy.NewMemoryStore()
	r := &fakeFetchReader{msgs: []kafkago.Message{
		msgAt(0, aisleDeclaredCE("ce-new", layoutT.Add(time.Hour), map[string]any{"accessClass": "LIFT_HIGH"})),
		msgAt(1, aisleDeclaredCE("ce-old", layoutT, map[string]any{"accessClass": "STEP"})),
	}}
	runLayoutUntilCommitted(t, newLayoutConsumer(r, store), r, 2)
	if p, _, _ := store.AccessProfileOf(context.Background(), "WH1-STOR-AMB-A07"); p.AccessClass != "LIFT_HIGH" {
		t.Fatalf("class = %q: a stale occurrence overwrote the copy", p.AccessClass)
	}
}

func TestFacilityLayoutConsumer_OtherTypesIgnoredAndCommitted(t *testing.T) {
	store := layoutcopy.NewMemoryStore()
	other := cloudEvent("ce-r", "/warehouse/facility-layout", "com.warehouse.wms.facility-layout.aisle.AisleRegistered", "WH1-STOR-AMB-A07",
		layoutT, "urn:warehouse:facility-layout:events:AisleRegistered:v1", map[string]any{"aisleId": "WH1-STOR-AMB-A07", "accessClass": "VNA"})
	r := &fakeFetchReader{msgs: []kafkago.Message{msgAt(7, other)}}
	runLayoutUntilCommitted(t, newLayoutConsumer(r, store), r, 1)
	if got := r.commits(); got[0] != 7 {
		t.Fatalf("commits = %v, want offset 7 committed past", got)
	}
	if _, ok, _ := store.AccessProfileOf(context.Background(), "WH1-STOR-AMB-A07"); ok {
		t.Fatal("an AisleRegistered must not create a profile")
	}
}

func TestFacilityLayoutConsumer_InvalidMessagesSkippedAndCommitted(t *testing.T) {
	store := layoutcopy.NewMemoryStore()
	r := &fakeFetchReader{msgs: []kafkago.Message{
		msgAt(0, []byte(`{"aisleId":"WH1-STOR-AMB-A07","accessClass":"VNA"}`)), // a flat message, not a CloudEvent
		msgAt(1, []byte(`not json`)),
		msgAt(2, aisleDeclaredCE("ce-noid", layoutT, map[string]any{"aisleId": ""})),
		msgAt(3, aisleDeclaredCE("ce-class", layoutT, map[string]any{"accessClass": "lift"})),
		msgAt(4, aisleDeclaredCE("ce-level", layoutT, map[string]any{"levelAccess": map[string]any{"a-b": "STEP"}})),
		msgAt(5, slotUnitCE("ce-unit", "pallet", layoutT)),
		msgAt(6, aisleDeclaredCE("ce-ok", layoutT, map[string]any{"accessClass": "STEP"})),
	}}
	runLayoutUntilCommitted(t, newLayoutConsumer(r, store), r, 7)
	if p, ok, _ := store.AccessProfileOf(context.Background(), "WH1-STOR-AMB-A07"); !ok || p.AccessClass != "STEP" {
		t.Fatalf("profile = %+v, %v; only the valid message may reach the copy, and it must still be applied", p, ok)
	}
	if _, ok, _ := store.HandlingUnitOf(context.Background(), "WH1-STOR-AMB-A07-03-06-B"); ok {
		t.Fatal("an invalid unit reached the copy")
	}
}

// A redelivery (the same CloudEvents id, e.g. after a lost commit) has no
// second effect.
func TestFacilityLayoutConsumer_RedeliveredIdIsDeduplicated(t *testing.T) {
	cp := &flakyLayoutCopy{MemoryStore: layoutcopy.NewMemoryStore()}
	msg := aisleDeclaredCE("ce-dup", layoutT, map[string]any{"accessClass": "STEP"})
	r := &fakeFetchReader{msgs: []kafkago.Message{msgAt(0, msg), msgAt(1, msg)}}
	runLayoutUntilCommitted(t, newLayoutConsumer(r, cp), r, 2)
	if cp.calls != 1 {
		t.Fatalf("the copy was written %d times, want 1", cp.calls)
	}
}

// A transient failure is retried on the SAME message and the offset is
// committed exactly once, after the success.
func TestFacilityLayoutConsumer_TransientFailureRetriedThenCommittedOnce(t *testing.T) {
	cp := &flakyLayoutCopy{MemoryStore: layoutcopy.NewMemoryStore(), failN: 2}
	r := &fakeFetchReader{fetchErrs: 1, msgs: []kafkago.Message{msgAt(0, aisleDeclaredCE("ce-flaky", layoutT, map[string]any{"accessClass": "VNA"}))}}
	c := newLayoutConsumer(r, cp)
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
	if p, ok, _ := cp.AccessProfileOf(context.Background(), "WH1-STOR-AMB-A07"); !ok || p.AccessClass != "VNA" {
		t.Fatalf("profile = %+v, %v; want the retried declaration", p, ok)
	}
}

// Stopping the consumer while a message keeps failing must NOT commit it.
func TestFacilityLayoutConsumer_StopDuringRetryDoesNotCommit(t *testing.T) {
	cp := &flakyLayoutCopy{MemoryStore: layoutcopy.NewMemoryStore(), failN: 1 << 30}
	r := &fakeFetchReader{msgs: []kafkago.Message{msgAt(0, aisleDeclaredCE("ce-down", layoutT, map[string]any{"accessClass": "VNA"}))}}
	c := newLayoutConsumer(r, cp)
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

func TestNewFacilityLayoutConsumer_RequiresGroup(t *testing.T) {
	if _, err := kafka.NewFacilityLayoutConsumer([]string{"broker:9092"}, kafka.FacilityLayoutTopic, "", nil, nil); err == nil {
		t.Fatal("an empty consumer group must be rejected")
	}
	c, err := kafka.NewFacilityLayoutConsumer([]string{"broker:9092"}, kafka.FacilityLayoutTopic, "group-under-test", nil, nil)
	if err != nil {
		t.Fatalf("NewFacilityLayoutConsumer: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
