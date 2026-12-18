package kafka_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/interleavinghintcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/packview"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/productclassificationcopy"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// fuzzedEventTypes are every CloudEvents type some consumer of this service dispatches
// on, plus one none of them knows. The fuzzer picks one by index so a mutated payload
// reaches every decode path, not just the "unknown type" early return.
var fuzzedEventTypes = []string{
	kafka.TypeWorkReleased,
	kafka.TypeTaskClaimed,
	kafka.TypeTaskCompleted,
	kafka.TypeLeaseExpired,
	kafka.TypeWeightDiscrepancyDetected,
	kafka.TypePackageManifested,
	kafka.TypeInterleavingHintIssued,
	kafka.TypeProductClassified,
	kafka.TypeProductPackLevelDeclared,
	kafka.TypeProductPackLevelRetired,
	kafka.TypeTransportAccepted,
	kafka.TypeTransportRejected,
	kafka.TypeContainerArrived,
	kafka.TypeTransportCompleted,
	kafka.TypeTransportFailed,
	"com.warehouse.wes.somebody.else.Unrelated",
}

func fuzzLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// fuzzEnvelope wraps data in a well-formed CloudEvents 1.0 structured-mode envelope;
// nil when the id makes the envelope unmarshalable.
func fuzzEnvelope(id, typ string, data []byte) []byte {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": typ,
		"time": "2026-10-08T14:00:00Z", "datacontenttype": "application/json",
	}
	if json.Valid(data) {
		env["data"] = json.RawMessage(data)
	} else {
		env["data"] = string(data)
	}
	b, err := json.Marshal(env)
	if err != nil {
		return nil
	}
	return b
}

// okProjection is a ProjectionStore that never fails.
type okProjection struct{}

func (okProjection) ApplyTaskClaimed(context.Context, string, string, string, string, time.Time) error {
	return nil
}

func (okProjection) ApplyTaskCompleted(context.Context, string, string, string, string, time.Time) error {
	return nil
}

func (okProjection) ApplyLeaseExpired(context.Context, string, string, string, string, time.Time) error {
	return nil
}

func (okProjection) ApplyWeightDiscrepancy(context.Context, string, string, string, time.Time) error {
	return nil
}

func (okProjection) ApplyPackageManifested(context.Context, string, string, string, time.Time, bool) error {
	return nil
}

// fuzzHandler is one consumer's Handle plus the errors it is allowed to return for an
// input that is deterministically bad. Every other outcome must be nil: the consumers
// whose Run retries until nil (InterleavingHint, PackLevel, ProductClassified) must
// never return a poison message as an error, or the partition wedges.
type fuzzHandler struct {
	name    string
	handle  func(context.Context, kafkago.Message) error
	allowed func(error) bool
}

func neverFails(error) bool { return false }

// isPoison is the classified poison of the dead-lettering consumers.
func isPoison(errs ...error) func(error) bool {
	return func(err error) bool {
		for _, want := range errs {
			if errors.Is(err, want) {
				return true
			}
		}
		return false
	}
}

func fuzzedHandlers() []fuzzHandler {
	lg := fuzzLogger()
	hints := kafka.NewInterleavingHintConsumerFromReader(nil, kafka.TaskInterleavingTopic,
		&usecases.ApplyInterleavingHint{Processed: memory.NewProcessedEventsRepo(), Hints: interleavinghintcopy.NewMemoryStore()}, lg)
	packs := kafka.NewPackLevelConsumerFromReader(nil, kafka.ProductMasterTopic,
		&usecases.ApplyPackLevel{Processed: memory.NewProcessedEventsRepo(), View: packview.NewMemoryStore()}, lg)
	classified := kafka.NewProductClassifiedConsumerFromReader(nil, kafka.ProductMasterTopic,
		&usecases.ApplyProductClassified{Processed: memory.NewProcessedEventsRepo(), Copy: productclassificationcopy.NewMemoryStore()}, lg)
	flow := kafka.NewMaterialFlowConsumerFromReader(nil, kafka.MaterialFlowControlTopic,
		&usecases.ApplyTransportFact{
			Tasks: memory.NewTaskRepo(), Processed: memory.NewProcessedEventsRepo(),
			Publisher: events.NewBufferedPublisher(), Clock: memory.NewFixedClock(time.Now()),
			Config: usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()},
		}, nil, lg)
	return []fuzzHandler{
		{"interleaving-hint", hints.Handle, neverFails},
		{"pack-level", packs.Handle, neverFails},
		{"product-classified", classified.Handle, neverFails},
		{"material-flow", flow.Handle, isPoison(cloudevents.ErrNotCloudEvent, kafka.ErrInvalidMaterialFlowFact)},
	}
}

// FuzzConsumersHandleEventData: a well-formed CloudEvent envelope of any known type
// around ANY data payload never panics a consumer, and only the classified poison
// errors of the dead-lettering consumers may come back.
func FuzzConsumersHandleEventData(f *testing.F) {
	f.Add(uint8(6), "ev-1", []byte(`{"hint_id":"h","station_id":"S","site_id":"X","expires_at":"2026-10-08T15:00:00Z","candidates":[{"rank":1,"task_id":"t"}]}`))
	f.Add(uint8(7), "ev-2", []byte(`{"sku":"SKU-1","version":2,"dot_hazard_class":3}`))
	f.Add(uint8(8), "ev-3", []byte(`{"sku":"SKU-1","level":"CASE","gtin":"24006381333935","version":3,"effective_from":"2026-10-06T20:00:00Z"}`))
	f.Add(uint8(9), "ev-4", []byte(`{"sku":"SKU-1","gtin":"24006381333935","version":3}`))
	f.Add(uint8(10), "ev-5", []byte(`{"transport_request_id":"r-attempt-1","container_id":"C","transport_order_id":"o","accepted_at":"2026-10-08T14:00:00Z"}`))
	f.Add(uint8(12), "ev-6", []byte(`{"queue_position":0}`))
	f.Add(uint8(7), "", []byte(`null`))
	f.Add(uint8(8), "ev-7", []byte(`[]`))
	handlers := fuzzedHandlers()
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		typ := fuzzedEventTypes[int(typeIdx)%len(fuzzedEventTypes)]
		raw := fuzzEnvelope(id, typ, data)
		if raw == nil {
			t.Skip()
		}
		for _, h := range handlers {
			if err := h.handle(context.Background(), kafkago.Message{Value: raw}); err != nil && !h.allowed(err) {
				t.Fatalf("%s consumer returned %v (type %s, data %q)", h.name, err, typ, data)
			}
		}
	})
}

// FuzzConsumersHandleRawMessage: any bytes at all on the topic never panic a consumer;
// a non-CloudEvent is skipped (nil) by the retrying consumers and classified
// ErrNotCloudEvent by the dead-lettering one.
func FuzzConsumersHandleRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte(`{"specversion":"1.0","id":"1","source":"/s","type":"` + kafka.TypeTransportAccepted + `"}`))
	f.Add([]byte{0x00, 0xff, '{'})
	handlers := fuzzedHandlers()
	f.Fuzz(func(t *testing.T, raw []byte) {
		for _, h := range handlers {
			if err := h.handle(context.Background(), kafkago.Message{Value: raw}); err != nil && !h.allowed(err) {
				t.Fatalf("%s consumer returned %v for raw %q", h.name, err, raw)
			}
		}
	})
}

// fuzzAnalytics builds the analytics consumer over never-failing fakes.
func fuzzAnalytics() *kafka.AnalyticsConsumer {
	return &kafka.AnalyticsConsumer{Projection: okProjection{}, Processed: memory.NewProcessedEventsRepo(), Logger: fuzzLogger()}
}

// FuzzAnalyticsHandleMessage: any bytes never panic the projector, and the only error
// is the one Run logs and skips: ErrNotCloudEvent, or an undecodable data payload of a
// projecting type.
func FuzzAnalyticsHandleMessage(f *testing.F) {
	f.Add(uint8(1), "a-1", []byte(`{"task_id":"t","task_type":"PICK","station_id":"S"}`), false)
	f.Add(uint8(5), "a-2", []byte(`{"package_id":"p","resolved":true,"on_time":true}`), false)
	f.Add(uint8(2), "a-3", []byte(`{"task_id":7}`), false)
	f.Add(uint8(0), "a-4", []byte(`{}`), true)
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte, asRaw bool) {
		raw := data
		if !asRaw {
			raw = fuzzEnvelope(id, fuzzedEventTypes[int(typeIdx)%len(fuzzedEventTypes)], data)
			if raw == nil {
				t.Skip()
			}
		}
		err := fuzzAnalytics().HandleMessage(context.Background(), raw)
		if err != nil && !errors.Is(err, cloudevents.ErrNotCloudEvent) && !strings.HasPrefix(err.Error(), "analytics: decode data") {
			t.Fatalf("analytics HandleMessage returned %v for %q", err, raw)
		}
	})
}

// fuzzWorkReleased builds the WorkReleased consumer over in-memory fakes and a catalogue
// that knows every path.
func fuzzWorkReleased() (*kafka.Consumer, *memory.TaskRepo) {
	tasks := memory.NewTaskRepo()
	return &kafka.Consumer{
		Apply:  newApplyWorkReleased(tasks, memory.NewProcessedEventsRepo(), testCatalogue()),
		Logger: fuzzLogger(),
	}, tasks
}

// fuzzTaskCount is the number of tasks of any type in any status.
func fuzzTaskCount(t *testing.T, tasks *memory.TaskRepo) int {
	t.Helper()
	total := 0
	types := []task.Type{task.Pick, task.Pack, task.Slam, task.Rebin, task.Dispatch, task.Arrival, task.Relocate, task.Replenish, task.BreakCase}
	statuses := []task.Status{task.Pending, task.Claimed, task.Completed, task.AwaitingContainer}
	for _, tt := range types {
		for _, st := range statuses {
			n, err := tasks.CountByTypeAndStatus(context.Background(), tt, st)
			if err != nil {
				t.Fatalf("CountByTypeAndStatus: %v", err)
			}
			total += n
		}
	}
	return total
}

// FuzzWorkReleasedHandleMessage: any bytes never panic the WorkReleased consumer, and
// its outcome is replay-safe: a refused message creates no task and leaves its
// CloudEvents id unclaimed (a redelivery is refused again, not swallowed as a
// duplicate), an applied one creates at most one task and a redelivery is a no-op.
func FuzzWorkReleasedHandleMessage(f *testing.F) {
	valid := `{"path_id":"PICK","work_unit_id":"o-1","cpt":"2026-08-21T23:00:00Z","ref":"r"}`
	f.Add("w-1", []byte(valid), false)
	f.Add("w-2", []byte(`{"path_id":"NOPE","work_unit_id":"o-1","cpt":"2026-08-21T23:00:00Z"}`), false)
	f.Add("w-3", []byte(`{"path_id":"RELOCATE","work_unit_id":"o-1","cpt":"2026-08-21T23:00:00Z"}`), false)
	f.Add("w-4", []byte(`{"path_id":"PICK","work_unit_id":"o-1","pick":{"sku":"S","quantity":0,"unit":"EACH"}}`), false)
	f.Add("w-5", []byte(`{"path_id":"DISPATCH","work_unit_id":"o-1","transfer_ref":"t","work_kind":"BOGUS"}`), false)
	f.Add("w-6", []byte(`{"specversion":"1.0"}`), true)
	f.Fuzz(func(t *testing.T, id string, data []byte, asRaw bool) {
		raw := data
		if !asRaw {
			raw = fuzzEnvelope(id, kafka.TypeWorkReleased, data)
			if raw == nil {
				t.Skip()
			}
		}
		c, tasks := fuzzWorkReleased()
		ctx := context.Background()
		first := c.HandleMessage(ctx, raw)
		created := fuzzTaskCount(t, tasks)
		second := c.HandleMessage(ctx, raw)
		if (first == nil) != (second == nil) {
			t.Fatalf("redelivery of %q changed outcome: first %v, second %v", raw, first, second)
		}
		if first != nil && created != 0 {
			t.Fatalf("refused message (%v) still created %d task(s): %q", first, created, raw)
		}
		if created > 1 {
			t.Fatalf("one WorkReleased created %d tasks: %q", created, raw)
		}
		if after := fuzzTaskCount(t, tasks); after != created {
			t.Fatalf("redelivery changed the task count %d -> %d: %q", created, after, raw)
		}
	})
}
