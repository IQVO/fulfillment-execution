package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"

	kafkago "github.com/segmentio/kafka-go"

	inboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/materialflow"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/system"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/observability"
)

// transportDeps is what buildTransport needs. newPort is the seam tests use
// to count client constructions; nil builds the real breaker-wrapped client.
type transportDeps struct {
	cfg       transportBootConfig
	storage   storageAdapters
	publisher ports.EventPublisher
	clock     ports.Clock
	brokers   []string
	logger    *slog.Logger
	newPort   func(baseURL string) ports.EquipmentCommandPort
}

// transportWiring is the material-flow-control edge of the process (plan 05b).
// Its zero value is MATERIAL_FLOW_CONTROL_MODE=off: nothing is built, no
// client exists (so nothing is ever dialled), no goroutine can start and the
// task use cases carry no transport edge.
type transportWiring struct {
	request    *usecases.RequestTransport
	dispatcher *usecases.DispatchTransport
	apply      *usecases.ApplyTransportFact
	kick       *transportKick
	consumer   *inboundkafka.MaterialFlowConsumer
	dlq        *kafkago.Writer
	closers    []func() error
}

func (w transportWiring) enabled() bool { return w.dispatcher != nil }

// close releases the consumer's reader and the DLQ writer; safe on the zero value.
func (w transportWiring) close() {
	for _, c := range w.closers {
		_ = c()
	}
}

// buildTransport applies the MODE gate. Only http builds anything. The
// client is lazy (it dials on its first request, like the inventory-storage
// and facility-layout edges), so there is no boot dial to wrap in bootretry:
// a first-dial reset after boot is a transient failure that the D7 policy
// retries under the SAME id and key until the attempt deadline.
func buildTransport(d transportDeps) (transportWiring, error) {
	if !d.cfg.config.Enabled() {
		return transportWiring{}, nil
	}
	if err := d.cfg.config.Validate(); err != nil {
		return transportWiring{}, fmt.Errorf("transport config: %w", err)
	}
	if strings.TrimSpace(d.cfg.consumerGroup) == "" {
		return transportWiring{}, errors.New("MATERIAL_FLOW_CONTROL_CONSUMER_GROUP is required when MATERIAL_FLOW_CONTROL_MODE=http")
	}
	newPort := d.newPort
	if newPort == nil {
		newPort = newMaterialFlowPort
	}
	kick := newTransportKick()
	cfg := d.cfg.config
	cfg.Retry.Jitter = jitterTenPercent // D7: the inter-attempt backoff is jittered
	s := d.storage
	w := transportWiring{
		kick:    kick,
		request: &usecases.RequestTransport{Commands: s.transportCommands, Config: cfg, Kicker: kick},
		dispatcher: &usecases.DispatchTransport{Tasks: s.taskRepo, Commands: s.transportCommands, Equipment: newPort(d.cfg.baseURL),
			Publisher: d.publisher, Clock: d.clock, Config: cfg, Kicker: kick, UnitOfWork: s.uow, Logger: d.logger},
		apply: &usecases.ApplyTransportFact{Tasks: s.taskRepo, Processed: s.processedEvents, Commands: s.transportCommands,
			Publisher: d.publisher, Clock: d.clock, Config: cfg, Kicker: kick, UnitOfWork: s.uow, Logger: d.logger},
	}
	// The DLQ topic warehouse.material-flow-control.events.dlq is created
	// like every other DLQ of the fleet: on the first write (the writer
	// allows auto topic creation), never by a boot step.
	dlq := newDeadLetterWriter(d.brokers) // the storage DLQ's constructor, not a second config
	consumer, err := inboundkafka.NewMaterialFlowConsumer(cfg.Mode, d.brokers, inboundkafka.MaterialFlowControlTopic, d.cfg.consumerGroup, w.apply, outboundkafka.NewDeadLetterSink(dlq), d.logger)
	if err != nil {
		_ = dlq.Close()
		return transportWiring{}, err
	}
	w.consumer = consumer
	w.dlq = dlq
	w.closers = []func() error{consumer.Close, dlq.Close}
	d.logger.Info("material-flow-control edge configured", "mode", cfg.Mode, "base_url", d.cfg.baseURL, "consumer_group", d.cfg.consumerGroup,
		"max_attempts", cfg.Retry.MaxAttempts, "attempt_deadline", cfg.Retry.AttemptDeadline, "circuit_breaker", "enabled")
	return w, nil
}

// jitterTenPercent spreads a backoff by +-10% so replicas and tasks that
// failed together do not retry together. It is applied only to the
// inter-attempt wait, never to the same-key curve.
func jitterTenPercent(d time.Duration) time.Duration {
	spread := int64(d) / 5
	if spread < 1 {
		return d
	}
	return d - d/10 + time.Duration(rand.Int64N(spread+1)) //nolint:gosec // jitter, not a secret
}

// newMaterialFlowPort is the real EquipmentCommandPort: the REST client
// behind its circuit breaker (Task 4). The breaker gauge is best effort,
// like the other edges'.
func newMaterialFlowPort(baseURL string) ports.EquipmentCommandPort {
	recorder, err := observability.NewCircuitBreakerMetrics()
	if err != nil {
		slog.Warn("circuit breaker metrics unavailable; the material-flow-control breaker runs without its gauge", "error", errdesc.Safe(err))
		return materialflow.NewBreakerClient(materialflow.NewClient(baseURL, nil), nil)
	}
	return materialflow.NewBreakerClient(materialflow.NewClient(baseURL, nil), recorder)
}

// transportRuntime holds what start launched: nil channels mean "not
// running" (mode off).
type transportRuntime struct {
	stopDispatcher context.CancelFunc
	dispatcherDone <-chan struct{}
	consumerDone   <-chan struct{}
}

// start launches the dispatcher goroutine and the MFC consumer. Mode off
// starts nothing and returns the zero runtime. consumerCtx is the shared
// consumers' context; the dispatcher gets its own so it stops AFTER them.
func (w transportWiring) start(consumerCtx context.Context, logger *slog.Logger) transportRuntime {
	if !w.enabled() {
		return transportRuntime{stopDispatcher: func() {}}
	}
	dispCtx, stop := context.WithCancel(context.Background())
	dispDone := make(chan struct{})
	go runTransportDispatcher(dispCtx, dispDone, w.dispatcher, w.kick.wake(), transportPollInterval, logger)
	consDone := make(chan struct{})
	go func() {
		defer close(consDone)
		logger.Info("kafka consumer starting", "topic", inboundkafka.MaterialFlowControlTopic)
		if err := w.consumer.Run(consumerCtx); err != nil {
			logger.Error("material-flow-control consumer stopped", "error", errdesc.Safe(err))
		}
	}()
	return transportRuntime{stopDispatcher: stop, dispatcherDone: dispDone, consumerDone: consDone}
}

// newCreateTask builds the CreateTask the HTTP surface and the WorkReleased
// consumer share. request is nil when the edge is off, so the use case is
// exactly today's.
func newCreateTask(storage storageAdapters, publisher ports.EventPublisher, request *usecases.RequestTransport) *usecases.CreateTask {
	return &usecases.CreateTask{Tasks: storage.taskRepo, Publisher: publisher, Clock: system.Clock{}, NewId: newTaskId, UnitOfWork: storage.uow, Transport: request}
}
