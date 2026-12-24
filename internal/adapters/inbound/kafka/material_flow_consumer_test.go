package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// scriptedReader serves a fixed list of messages, then blocks until ctx
// ends; every commit is recorded in order.
type scriptedReader struct {
	mu      sync.Mutex
	msgs    []kafkago.Message
	next    int
	commits []int64
	onFetch func(i int)
}

func (r *scriptedReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	r.mu.Lock()
	if r.next < len(r.msgs) {
		m := r.msgs[r.next]
		i := r.next
		r.next++
		cb := r.onFetch
		r.mu.Unlock()
		if cb != nil {
			cb(i)
		}
		return m, nil
	}
	r.mu.Unlock()
	<-ctx.Done()
	return kafkago.Message{}, ctx.Err()
}

func (r *scriptedReader) CommitMessages(_ context.Context, msgs ...kafkago.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range msgs {
		r.commits = append(r.commits, m.Offset)
	}
	return nil
}

func (r *scriptedReader) committed() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int64{}, r.commits...)
}

type recordingApplier struct {
	mu    sync.Mutex
	facts []usecases.TransportFact
	errs  []error // consumed one per call; nil entry or exhausted = success
	hook  func(f usecases.TransportFact)
}

func (a *recordingApplier) Execute(_ context.Context, f usecases.TransportFact) error {
	a.mu.Lock()
	a.facts = append(a.facts, f)
	var err error
	if len(a.errs) > 0 {
		err, a.errs = a.errs[0], a.errs[1:]
	}
	hook := a.hook
	a.mu.Unlock()
	if hook != nil {
		hook(f)
	}
	return err
}

func (a *recordingApplier) calls() []usecases.TransportFact {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]usecases.TransportFact{}, a.facts...)
}

type fakeSink struct {
	mu   sync.Mutex
	msgs []kafkago.Message
	err  error
}

func (s *fakeSink) WriteMessages(_ context.Context, msgs ...kafkago.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.msgs = append(s.msgs, msgs...)
	return s.err
}

func (s *fakeSink) written() []kafkago.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]kafkago.Message{}, s.msgs...)
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func goodMsg(t *testing.T, offset int64, id string) kafkago.Message {
	t.Helper()
	return kafkago.Message{Topic: MaterialFlowControlTopic, Offset: offset, Key: []byte("k-" + id),
		Value: mfcCE(t, id, TypeTransportAccepted, mfcData(usecases.TransportFactAccepted))}
}

// runUntil runs the consumer until done() or the 5 s test deadline.
func runUntil(t *testing.T, c *MaterialFlowConsumer, done func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan error, 1)
	go func() { finished <- c.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for !done() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-finished; err != nil {
		t.Fatalf("Run returned %v, want nil on cancellation", err)
	}
	if !done() {
		t.Fatal("condition not reached before the deadline")
	}
}

func newTestConsumer(r fetchCommitReader, a TransportFactApplier, s DeadLetterSink) *MaterialFlowConsumer {
	return NewMaterialFlowConsumerFromReader(r, MaterialFlowControlTopic, a, s, discardLogger()).
		WithRetryIntervals(time.Millisecond, 2*time.Millisecond)
}

func TestMaterialFlowConsumer_ConsumedTypesAreTheDeclaredFive(t *testing.T) {
	got := strings.Join(MaterialFlowConsumedTypes(), ",")
	for _, typ := range mfcDeclared {
		if !strings.Contains(got, typ) {
			t.Errorf("MaterialFlowConsumedTypes() misses %s", typ)
		}
	}
	if n := len(MaterialFlowConsumedTypes()); n != len(mfcDeclared) {
		t.Errorf("MaterialFlowConsumedTypes() has %d types, want %d", n, len(mfcDeclared))
	}
}

func TestMaterialFlowConsumer_HandleDispatchesByFullType(t *testing.T) {
	for kind, typ := range mfcDeclared {
		app := &recordingApplier{}
		c := newTestConsumer(&scriptedReader{}, app, &fakeSink{})
		err := c.Handle(context.Background(), kafkago.Message{Topic: "any-topic", Value: mfcCE(t, "id-"+string(kind), typ, mfcData(kind))})
		got := app.calls()
		if err != nil || len(got) != 1 || got[0].Kind != kind || got[0].EventID != "id-"+string(kind) {
			t.Errorf("%s: err=%v facts=%+v", kind, err, got)
		}
	}
}

func TestMaterialFlowConsumer_UnknownTypesAreSkippedWithoutEffect(t *testing.T) {
	app, sink := &recordingApplier{}, &fakeSink{}
	rec := newCRLFRecorder()
	c := NewMaterialFlowConsumerFromReader(&scriptedReader{}, MaterialFlowControlTopic, app, sink, slog.New(rec))
	for _, typ := range []string{
		mfcTypePrefix + "containertrack.ContainerSentToClarification",
		mfcTypePrefix + "subsystemcapacity.SubsystemCapacityChanged",
		mfcTypePrefix + "arearestriction.AreaRestricted",
		"com.warehouse.wes.somebody-else.thing.Happened" + crlfForged,
	} {
		if err := c.Handle(context.Background(), kafkago.Message{Value: mfcCE(t, "x"+crlfForged, typ, map[string]any{"k": 1})}); err != nil {
			t.Errorf("%s: err = %v, want nil", typ, err)
		}
	}
	if len(app.calls()) != 0 || len(sink.written()) != 0 {
		t.Fatalf("a skipped type had an effect: facts=%v dlq=%d", app.calls(), len(sink.written()))
	}
	rec.assertNoLineBreaks(t, 4) // each skip is logged, sanitised
}

func TestMaterialFlowConsumer_HandleReportsPoisonAsTypedErrors(t *testing.T) {
	c := newTestConsumer(&scriptedReader{}, &recordingApplier{}, &fakeSink{})
	if err := c.Handle(context.Background(), kafkago.Message{Value: []byte(`not json`)}); !errors.Is(err, cloudevents.ErrNotCloudEvent) {
		t.Errorf("garbage err = %v, want ErrNotCloudEvent", err)
	}
	d := mfcData(usecases.TransportFactCompleted)
	delete(d, "completed_at")
	if err := c.Handle(context.Background(), kafkago.Message{Value: mfcCE(t, "p", TypeTransportCompleted, d)}); !errors.Is(err, ErrInvalidMaterialFlowFact) {
		t.Errorf("missing field err = %v, want ErrInvalidMaterialFlowFact", err)
	}
}

func TestMaterialFlowConsumer_RunCommitsOnlyAfterTheHandlerReturned(t *testing.T) {
	r := &scriptedReader{msgs: []kafkago.Message{goodMsg(t, 0, "a"), goodMsg(t, 1, "b")}}
	app := &recordingApplier{}
	app.hook = func(f usecases.TransportFact) {
		want := 0
		if f.EventID == "b" {
			want = 1
		}
		if n := len(r.committed()); n != want {
			t.Errorf("fact %s applied with %d commits already made, want %d (commit only after the handler returned)", f.EventID, n, want)
		}
	}
	runUntil(t, newTestConsumer(r, app, &fakeSink{}), func() bool { return len(r.committed()) == 2 })
}

func TestMaterialFlowConsumer_PoisonGoesToTheDLQAtOnceThenTheLoopContinues(t *testing.T) {
	bad := mfcData(usecases.TransportFactRejected)
	delete(bad, "reason")
	r := &scriptedReader{msgs: []kafkago.Message{
		{Topic: MaterialFlowControlTopic, Partition: 3, Offset: 10, Key: []byte("junk"), Value: []byte(`{"flat":"envelope"}`)},
		{Topic: MaterialFlowControlTopic, Partition: 3, Offset: 11, Key: []byte("bad"), Value: mfcCE(t, "bad", TypeTransportRejected, bad)},
		goodMsg(t, 12, "good"),
	}}
	app, sink := &recordingApplier{}, &fakeSink{}
	runUntil(t, newTestConsumer(r, app, sink), func() bool { return len(r.committed()) == 3 })

	if got := app.calls(); len(got) != 1 || got[0].EventID != "good" {
		t.Fatalf("applied = %+v, want only the good fact (poison is never retried or applied)", got)
	}
	dl := sink.written()
	if len(dl) != 2 {
		t.Fatalf("dead-lettered %d, want 2", len(dl))
	}
	for i, wantKey := range []string{"junk", "bad"} {
		m := dl[i]
		if string(m.Key) != wantKey || m.Topic != MaterialFlowControlTopic+".dlq" {
			t.Errorf("dlq[%d] key=%q topic=%q", i, m.Key, m.Topic)
		}
		hdr := map[string]string{}
		for _, h := range m.Headers {
			hdr[h.Key] = string(h.Value)
		}
		for _, k := range []string{"x-dlq-error", "x-dlq-original-topic", "x-dlq-original-partition", "x-dlq-original-offset", "x-dlq-failed-at"} {
			if hdr[k] == "" {
				t.Errorf("dlq[%d] lacks header %s (%v)", i, k, hdr)
			}
		}
		if hdr["x-dlq-original-partition"] != "3" {
			t.Errorf("dlq[%d] original partition = %q", i, hdr["x-dlq-original-partition"])
		}
	}
	if string(dl[1].Value) != string(r.msgs[1].Value) {
		t.Error("dead-lettered value must be the original bytes")
	}
}

func TestMaterialFlowConsumer_TransientErrorRetriesTheSameMessageThenSucceeds(t *testing.T) {
	r := &scriptedReader{msgs: []kafkago.Message{goodMsg(t, 0, "a")}}
	app, sink := &recordingApplier{errs: []error{errors.New("db blip"), errors.New("db blip")}}, &fakeSink{}
	runUntil(t, newTestConsumer(r, app, sink), func() bool { return len(r.committed()) == 1 })
	if n := len(app.calls()); n != 3 {
		t.Errorf("apply calls = %d, want 3 (two failures then success)", n)
	}
	if len(sink.written()) != 0 {
		t.Error("a healed transient error must not be dead-lettered")
	}
}

func TestMaterialFlowConsumer_ExhaustedRetriesDeadLetterThenCommit(t *testing.T) {
	r := &scriptedReader{msgs: []kafkago.Message{goodMsg(t, 0, "a"), goodMsg(t, 1, "b")}}
	boom := errors.New("db down")
	app, sink := &recordingApplier{errs: []error{boom, boom, boom}}, &fakeSink{}
	runUntil(t, newTestConsumer(r, app, sink), func() bool { return len(r.committed()) == 2 })
	if n := len(app.calls()); n != 4 {
		t.Errorf("apply calls = %d, want 3 attempts on the first message + 1", n)
	}
	if dl := sink.written(); len(dl) != 1 || string(dl[0].Key) != "k-a" {
		t.Errorf("dlq = %+v, want exactly the first message", dl)
	}
}

func TestMaterialFlowConsumer_ShutdownMidHandleNeitherCommitsNorDeadLetters(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	r := &scriptedReader{msgs: []kafkago.Message{goodMsg(t, 0, "a")}}
	app, sink := &recordingApplier{errs: []error{errors.New("interrupted")}}, &fakeSink{}
	app.hook = func(usecases.TransportFact) { cancel() }
	if err := newTestConsumer(r, app, sink).Run(ctx); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if len(r.committed()) != 0 || len(sink.written()) != 0 {
		t.Fatalf("commits=%v dlq=%d, want neither (the message is redelivered)", r.committed(), len(sink.written()))
	}
}

func TestMaterialFlowConsumer_CancelledContextIsCheckedBeforeEveryDLQCall(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	r := &scriptedReader{msgs: []kafkago.Message{{Topic: MaterialFlowControlTopic, Value: []byte(`junk`)}}}
	r.onFetch = func(int) { cancel() }
	sink := &fakeSink{}
	if err := newTestConsumer(r, &recordingApplier{}, sink).Run(ctx); err != nil {
		t.Fatalf("Run = %v", err)
	}
	if len(sink.written()) != 0 || len(r.committed()) != 0 {
		t.Fatalf("dlq=%d commits=%v after cancellation, want none", len(sink.written()), r.committed())
	}
}

// A fact for an id this service never issued is a logged skip inside the
// REAL use case: nothing reaches the DLQ and the offset is committed.
func TestMaterialFlowConsumer_ForeignIdFactsNeverReachTheDLQ(t *testing.T) {
	foreign := mfcData(usecases.TransportFactAccepted)
	foreign["transport_request_id"] = "someone-elses-task-attempt-1"
	odd := mfcData(usecases.TransportFactAccepted)
	odd["transport_request_id"] = "no-attempt-suffix"
	r := &scriptedReader{msgs: []kafkago.Message{
		{Topic: MaterialFlowControlTopic, Offset: 0, Value: mfcCE(t, "f1", TypeTransportAccepted, foreign)},
		{Topic: MaterialFlowControlTopic, Offset: 1, Value: mfcCE(t, "f2", TypeTransportAccepted, odd)},
	}}
	apply := &usecases.ApplyTransportFact{Tasks: memory.NewTaskRepo(), Processed: memory.NewProcessedEventsRepo(),
		Publisher: events.NewBufferedPublisher(), Clock: memory.NewFixedClock(time.Now()),
		Config: usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()}}
	sink := &fakeSink{}
	runUntil(t, newTestConsumer(r, apply, sink), func() bool { return len(r.committed()) == 2 })
	if n := len(sink.written()); n != 0 {
		t.Fatalf("%d foreign-id facts were dead-lettered, want 0", n)
	}
}

func TestMaterialFlowConsumer_ModeGateBuildsNoReaderWhenOff(t *testing.T) {
	app := &recordingApplier{}
	for _, mode := range []usecases.TransportMode{usecases.TransportModeOff, ""} {
		c, err := NewMaterialFlowConsumer(mode, []string{"localhost:1"}, MaterialFlowControlTopic, "g", app, nil, nil)
		if c != nil || err != nil {
			t.Errorf("mode %q = (%v, %v), want (nil, nil): no consumer at all", mode, c, err)
		}
	}
	if _, err := NewMaterialFlowConsumer("permissive", nil, MaterialFlowControlTopic, "g", app, nil, nil); !errors.Is(err, usecases.ErrInvalidTransportMode) {
		t.Errorf("permissive err = %v, want ErrInvalidTransportMode", err)
	}
	if _, err := NewMaterialFlowConsumer(usecases.TransportModeHTTP, []string{"localhost:1"}, MaterialFlowControlTopic, "", app, nil, nil); err == nil {
		t.Error("http mode without a consumer group must fail loud")
	}
	c, err := NewMaterialFlowConsumer(usecases.TransportModeHTTP, []string{"localhost:1"}, MaterialFlowControlTopic, "g", app, nil, nil)
	if err != nil || c == nil {
		t.Fatalf("http mode = (%v, %v), want a consumer", c, err)
	}
	_ = c.Close()
}

func TestMaterialFlowConsumerGroup_DefaultsWhenTheEnvIsBlank(t *testing.T) {
	if got := MaterialFlowConsumerGroup(""); got != "fulfillment-execution.material-flow-control-events" {
		t.Errorf("default group = %q", got)
	}
	if got := MaterialFlowConsumerGroup("  "); got != DefaultMaterialFlowConsumerGroup {
		t.Errorf("blank group = %q", got)
	}
	if got := MaterialFlowConsumerGroup("custom-group"); got != "custom-group" {
		t.Errorf("env group = %q", got)
	}
}

// Poison is dead-lettered on the FIRST attempt: no "retrying" line is ever
// logged for it (a transient failure logs one per retry).
func TestMaterialFlowConsumer_PoisonIsNeverRetried(t *testing.T) {
	r := &scriptedReader{msgs: []kafkago.Message{{Topic: MaterialFlowControlTopic, Offset: 0, Value: []byte(`junk`)}}}
	sink, rec := &fakeSink{}, newCRLFRecorder()
	c := NewMaterialFlowConsumerFromReader(r, MaterialFlowControlTopic, &recordingApplier{}, sink, slog.New(rec)).
		WithRetryIntervals(time.Millisecond, 2*time.Millisecond)
	runUntil(t, c, func() bool { return len(r.committed()) == 1 })
	if len(sink.written()) != 1 {
		t.Fatalf("dlq = %d, want 1", len(sink.written()))
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, r := range *rec.records {
		if strings.Contains(r.Message, "retrying") {
			t.Fatalf("poison was retried: %q", r.Message)
		}
	}
}

// A broken payload of a DECLARED type (TransportRejected without reason) is
// poison: no retry log, the applier never called, one DLQ write (M3).
func TestMaterialFlowConsumer_BrokenDeclaredPayloadIsNeverRetried(t *testing.T) {
	bad := mfcData(usecases.TransportFactRejected)
	delete(bad, "reason")
	r := &scriptedReader{msgs: []kafkago.Message{{Topic: MaterialFlowControlTopic, Offset: 0, Key: []byte("bad"),
		Value: mfcCE(t, "bad", TypeTransportRejected, bad)}}}
	app, sink, rec := &recordingApplier{}, &fakeSink{}, newCRLFRecorder()
	c := NewMaterialFlowConsumerFromReader(r, MaterialFlowControlTopic, app, sink, slog.New(rec)).
		WithRetryIntervals(time.Millisecond, 2*time.Millisecond)
	runUntil(t, c, func() bool { return len(r.committed()) == 1 })
	if len(sink.written()) != 1 {
		t.Fatalf("dlq = %d, want 1", len(sink.written()))
	}
	if n := len(app.calls()); n != 0 {
		t.Fatalf("applier called %d times, want 0", n)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, r := range *rec.records {
		if strings.Contains(r.Message, "retrying") {
			t.Fatalf("a broken declared payload was retried: %q", r.Message)
		}
	}
}

// One source of truth: the declared list and the dispatch map hold the same
// types, so the contract test (which iterates the list) cannot miss one (M5).
func TestMaterialFlowConsumer_DeclaredListIsTheDispatchMap(t *testing.T) {
	var keys []string
	for k := range consumedFacts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	got := MaterialFlowConsumedTypes()
	if !sort.StringsAreSorted(got) || !slices.Equal(keys, got) {
		t.Fatalf("MaterialFlowConsumedTypes() = %v, dispatch map keys = %v", got, keys)
	}
}
