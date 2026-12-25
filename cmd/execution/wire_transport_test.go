package main

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/system"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// countingMFC is a stand-in material-flow-control that counts every call.
func countingMFC(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	t.Cleanup(srv.Close)
	return srv, &hits
}

type transportRig struct {
	deps     transportDeps
	built    atomic.Int32
	baseSeen string
}

func newTransportRig(t *testing.T, cfg transportBootConfig) *transportRig {
	t.Helper()
	r := &transportRig{}
	r.deps = transportDeps{
		cfg:       cfg,
		storage:   storageAdapters{taskRepo: memory.NewTaskRepo(), processedEvents: memory.NewProcessedEventsRepo(), transportCommands: memory.NewTransportCommands(), uow: &openUoW{}},
		publisher: events.NewBufferedPublisher(),
		clock:     system.Clock{},
		brokers:   []string{"127.0.0.1:1"},
		logger:    quietLogger(),
		newPort: func(base string) ports.EquipmentCommandPort {
			r.built.Add(1)
			r.baseSeen = base
			return memory.NewEquipmentCommands()
		},
	}
	return r
}

func httpTransportConfig(base string) transportBootConfig {
	return transportBootConfig{
		config:        usecases.TransportConfig{Mode: usecases.TransportModeHTTP, Retry: usecases.DefaultTransportRetryConfig()},
		baseURL:       base,
		consumerGroup: "g-mfc",
	}
}

// RED criterion 3 / carry 5: MODE=off wires NOTHING: no client built (so no
// dial), no dispatcher, no consumer, no kick, no use case for the task
// paths. A stray base URL in off mode is never touched.
func TestBuildTransport_OffWiresNothing(t *testing.T) {
	srv, hits := countingMFC(t)
	for _, mode := range []usecases.TransportMode{usecases.TransportModeOff, ""} {
		rig := newTransportRig(t, transportBootConfig{config: usecases.TransportConfig{Mode: mode, Retry: usecases.DefaultTransportRetryConfig()}, baseURL: srv.URL, consumerGroup: "g"})
		w, err := buildTransport(rig.deps)
		if err != nil {
			t.Fatalf("mode %q: %v", mode, err)
		}
		if w.enabled() || w.request != nil || w.dispatcher != nil || w.consumer != nil || w.kick != nil {
			t.Fatalf("mode %q must wire nothing: %+v", mode, w)
		}
		if rig.built.Load() != 0 || hits.Load() != 0 {
			t.Fatalf("mode %q: client built %d times, %d calls to MFC: zero dials expected", mode, rig.built.Load(), hits.Load())
		}
		rt := w.start(t.Context(), quietLogger())
		if rt.dispatcherDone != nil || rt.consumerDone != nil {
			t.Fatalf("mode %q: no goroutine may start", mode)
		}
		w.close() // must be safe on the zero wiring
	}
}

// http mode builds the client ONCE with the configured base URL (only http
// mode constructs the breaker-wrapped client), the use cases, the dispatcher
// and the consumer, and dials nothing at boot (the client is lazy; a first
// dial reset is absorbed by the D7 same-key retry, not by bootretry).
func TestBuildTransport_HTTPWiresTheEdgeWithoutDialing(t *testing.T) {
	srv, hits := countingMFC(t)
	rig := newTransportRig(t, httpTransportConfig(srv.URL))
	w, err := buildTransport(rig.deps)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	for name, present := range map[string]bool{"request": w.request != nil, "dispatcher": w.dispatcher != nil, "apply": w.apply != nil, "consumer": w.consumer != nil, "kick": w.kick != nil} {
		if !present {
			t.Fatalf("http mode must wire the whole edge: %s is missing", name)
		}
	}
	if rig.built.Load() != 1 || rig.baseSeen != srv.URL {
		t.Fatalf("the client must be built once against the base URL, built=%d base=%q", rig.built.Load(), rig.baseSeen)
	}
	if hits.Load() != 0 {
		t.Fatalf("nothing may be called at boot, got %d calls", hits.Load())
	}
	if w.request.Kicker != w.kick || w.dispatcher.Kicker != w.kick || w.apply.Kicker != w.kick {
		t.Fatal("every enqueue path must kick the SAME dispatcher wake-up")
	}
	if w.dispatcher.UnitOfWork == nil || w.request.Config.Mode != usecases.TransportModeHTTP {
		t.Fatalf("dispatcher/use cases misconfigured: %+v", w.dispatcher)
	}
}

// The wiring refuses what loadBootConfig would have refused: it is the last
// line against a zero retry value reaching the loop.
func TestBuildTransport_RefusesAnInvalidRetryConfig(t *testing.T) {
	cfg := httpTransportConfig("http://mfc.invalid")
	cfg.config.Retry.MaxAttempts = 0
	if _, err := buildTransport(newTransportRig(t, cfg).deps); err == nil {
		t.Fatal("a zero MaxAttempts must refuse the wiring")
	}
}

func TestBuildTransport_HTTPNeedsAConsumerGroup(t *testing.T) {
	cfg := httpTransportConfig("http://mfc.invalid")
	cfg.consumerGroup = " "
	if _, err := buildTransport(newTransportRig(t, cfg).deps); err == nil {
		t.Fatal("the consumer needs a group")
	}
}

// Carry 5, "legacy unchanged": with the mode off the task use cases are the
// ones of today: CreateTask and CompleteTask carry no Transport, so no
// command is ever enqueued and no task enters AwaitingContainer.
func TestLegacyUnchanged_OffModeLeavesTheTaskUseCasesUntouched(t *testing.T) {
	rig := newTransportRig(t, transportBootConfig{})
	w, err := buildTransport(rig.deps)
	if err != nil {
		t.Fatal(err)
	}
	h := buildHandlers(rig.deps.storage, rig.deps.publisher, system.Clock{}, nil, nil, nil, nil,
		newCreateTask(rig.deps.storage, rig.deps.publisher, w.request), nil, quietLogger(), nil, w.request, usecases.EquipmentClaims{})
	if h.CompleteTask.Transport != nil || h.CreateTask.Transport != nil {
		t.Fatalf("off mode: no use case may carry the transport edge (create=%v complete=%v)", h.CreateTask.Transport, h.CompleteTask.Transport)
	}
}

func TestHTTPMode_TaskUseCasesCarryTheTransportEdge(t *testing.T) {
	rig := newTransportRig(t, httpTransportConfig("http://mfc.invalid"))
	w, err := buildTransport(rig.deps)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	h := buildHandlers(rig.deps.storage, rig.deps.publisher, system.Clock{}, nil, nil, nil, nil,
		newCreateTask(rig.deps.storage, rig.deps.publisher, w.request), nil, quietLogger(), nil, w.request, usecases.EquipmentClaims{})
	if h.CompleteTask.Transport != w.request || h.CreateTask.Transport != w.request {
		t.Fatal("http mode: CreateTask and CompleteTask must share the one RequestTransport")
	}
}

// The inter-attempt backoff is jittered +-10% (D7), never beyond.
func TestJitterTenPercent_StaysWithinTenPercent(t *testing.T) {
	d := 2 * time.Minute
	for i := 0; i < 2000; i++ {
		if got := jitterTenPercent(d); got < d-d/10 || got > d+d/10 {
			t.Fatalf("jitter %v out of +-10%% of %v", got, d)
		}
	}
	if jitterTenPercent(0) != 0 {
		t.Fatal("zero stays zero")
	}
}

func TestBuildTransport_HTTPJittersTheBackoff(t *testing.T) {
	rig := newTransportRig(t, httpTransportConfig("http://mfc.invalid"))
	w, err := buildTransport(rig.deps)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	if w.dispatcher.Config.Retry.Jitter == nil || w.apply.Config.Retry.Jitter == nil {
		t.Fatal("the dispatcher and the fact consumer must both jitter the new-attempt backoff")
	}
}

// The MFC consumer's DLQ writer carries AllowAutoTopicCreation (P5b-R9): the
// first poison record creates <topic>.dlq; without the flag it is dropped.
func TestBuildTransport_DLQWriterAutoCreatesTheTopic(t *testing.T) {
	srv, _ := countingMFC(t)
	w, err := buildTransport(newTransportRig(t, httpTransportConfig(srv.URL)).deps)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	if w.dlq == nil || !w.dlq.AllowAutoTopicCreation {
		t.Fatal("the MFC DLQ writer must allow auto topic creation (same constructor as the storage DLQ)")
	}
}
