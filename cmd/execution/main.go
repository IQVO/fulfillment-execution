// Command execution is the composition root for the Fulfillment Execution
// service: it wires env config to adapters, adapters to use cases, and use
// cases to the HTTP router, the Kafka consumers and the outbox relay, all on
// real Postgres and real Kafka (the real-wiring ADR: there is no in-memory
// runtime and no log sink).
//
// Environment (every REQUIRED variable is a boot error that names it, before
// the listener binds):
//
//	DATABASE_URL                           Postgres DSN (REQUIRED)
//	MIGRATIONS_DATABASE_URL                direct DSN for the boot migrations (default DATABASE_URL)
//	MIGRATIONS_PATH                        golang-migrate source directory (default migrations)
//	KAFKA_BROKERS                          comma-separated brokers (REQUIRED: relay, consumers, /readyz)
//	WORK_RELEASED_CONSUMER_GROUP           stable group of the WorkReleased consumer (REQUIRED)
//	PRODUCT_CLASSIFICATION_CONSUMER_GROUP  stable group of the ProductClassified consumer (REQUIRED)
//	TASK_INTERLEAVING_CONSUMER_GROUP       stable group of the InterleavingHintIssued consumer (REQUIRED)
//	PRODUCT_CLASSIFICATION_MODE            kafka (default); permissive/off/http are boot errors
//	TASK_INTERLEAVING_MODE                 kafka (default); permissive/off are boot errors
//	COUNT_TASKS_MODE                       off (default) | on — COUNT tasks from released work (ADR 0081)
//	PICK_BATCH_MODE                        off (default) | shadow | on — the pick-batching
//	                                       rollout gate (ADR 0063); anything else is a boot
//	                                       error. PICK_BATCH_MAXIMUM (default 4) is the D4
//	                                       batch-size setting, a tuning knob.
//	CLAIM_REQUIRES_CHECKIN                 true (default) | false — true refuses a claim
//	                                       (task-claims, work-batches) at a station nobody is
//	                                       checked in at, 409 station-not-checked-in (ADR 0071);
//	                                       false is the operator's switch off; anything else
//	                                       is a boot error.
//	EQUIPMENT_REQUIREMENTS                 off (default) | shadow | on — the equipment-requirements
//	                                       rollout gate (ADR 0072); anything else is a boot error.
//	                                       off starts nothing new; shadow and on start the
//	                                       facility-layout consumer that fills the layout copy
//	                                       (ADR 0073) and the equipment-management consumer that
//	                                       fills the equipment copy the claim reads (ADR 0074).
//	FACILITY_LAYOUT_CONSUMER_GROUP         stable group of the layout consumer (REQUIRED when
//	                                       EQUIPMENT_REQUIREMENTS is shadow or on, unused in off)
//	EQUIPMENT_CONSUMER_GROUP               stable group of the equipment consumer (REQUIRED when
//	                                       EQUIPMENT_REQUIREMENTS is shadow or on, unused in off)
//	EQUIPMENT_REQUIREMENTS_SITES           comma-separated site ids the gate is limited to (empty:
//	                                       every site in shadow or on); an empty entry is a boot error
//	EVENT_PUBLISHER                        kafka (default); log is a boot error
//	OUTBOX_RELAY_INTERVAL, OUTBOX_MAX_ATTEMPTS, PATH_CATALOGUE_SOURCE, PATH_CATALOGUE_FILE,
//	LOCATION_ROLE_MODE, FACILITY_LAYOUT_BASE_URL, HTTP_ADDR, LOG_LEVEL, OTEL_*
//	MATERIAL_FLOW_CONTROL_MODE             off (default) | http — the relationship-1 edge to
//	                                       material-flow-control (plan 05b); permissive is a boot
//	                                       error. off never calls MFC, starts no consumer and no
//	                                       dispatcher: tasks behave exactly as before.
//	MATERIAL_FLOW_CONTROL_BASE_URL         MFC REST base URL (REQUIRED when the mode is http)
//	MATERIAL_FLOW_CONTROL_CONSUMER_GROUP   group of the warehouse.material-flow-control.events
//	                                       consumer (default fulfillment-execution.material-flow-control-events)
//	MATERIAL_FLOW_CONTROL_PICK_STATION     goods-to-person station a released PICK that carries a container id is
//	                                       sent to (default unset: such a pick does not engage the transport path)
//	TRANSPORT_MAX_ATTEMPTS                 attempts per leg, each with a new request id (default 3, >= 1)
//	TRANSPORT_ATTEMPT_DEADLINE             same-key retry window of one attempt (default 300s, > 0)
//	TRANSPORT_RETRY_BACKOFF                CSV waits before attempt 2, 3... (default 30s,2m,10m;
//	                                       at least TRANSPORT_MAX_ATTEMPTS-1 steps, each > 0)
//
// GET /readyz is 200 only while Postgres answers a ping AND a Kafka broker
// answers a metadata request (verdict cached 3s, bounded 2s) and, with
// PATH_CATALOGUE_SOURCE=kafka, after the catalogue replay; /healthz is
// liveness only.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"

	inboundhttp "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/http"
	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafkacatalog"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/system"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	pack "github.com/claudioed/fulfillment-execution/internal/domain/package"
	"github.com/claudioed/fulfillment-execution/internal/observability"
)

// workReleasedTopic is the topic wes-work-planning publishes WorkReleased
// events to.
const workReleasedTopic = "warehouse.work-planning.events"

func main() {
	if err := run(context.Background()); err != nil {
		slog.Error("service exited with error", "error", errdesc.Safe(err))
		os.Exit(1)
	}
}

// run boots the service and serves until SIGINT/SIGTERM or until ctx is
// cancelled (the integration test stops the real entry point that way).
func run(ctx context.Context) error {
	logger := newLogger(getenv("LOG_LEVEL", "info"))
	slog.SetDefault(logger)

	// Misconfiguration is refused before anything is opened or bound.
	cfg, err := loadBootConfig(os.Getenv)
	if err != nil {
		return err
	}

	// Fail fast on a hand-transcription slip in the DOT segregation matrix
	// (was a package init in internal/domain/package; the composition root
	// now owns the check explicitly).
	if err := pack.ValidateSegregationMatrix(); err != nil {
		return err
	}

	// Telemetry comes up right after the config check and before any
	// adapter, so everything built below is instrumented. An unreachable
	// Collector is not fatal: the OTLP exporters dial lazily, so the service
	// starts and serves normally with telemetry dropped on the floor.
	defer telemetryCloser(setupTelemetry(ctx, logger), logger)()

	metrics := buildMetrics(logger)

	// consumerCtx/cancelConsumer are declared here because the Kafka
	// catalogue source starts its consumer loop inside loadCatalogue: the
	// loop must be RUNNING before the replay wait below, which blocks on
	// messages actually being read.
	consumerCtx, cancelConsumer := context.WithCancel(context.Background())
	defer cancelConsumer()

	// In Kafka mode the replay runs in the background from here on; the
	// wait for it (waitCatalogue) happens only after the HTTP listener is
	// up (gap fix D24, ADR-0044). File mode returns a nil waitCatalogue.
	catalogue, err := loadCatalogue(ctx, consumerCtx, cfg.kafkaBrokers, logger)
	if err != nil {
		return err
	}
	defer closeCatalogue(catalogue.kafka)

	storage, err := openStorage(ctx, logger, cfg.databaseURL, cfg.migrationsDatabaseURL, cfg.migrationsPath)
	if err != nil {
		return err
	}
	defer storage.pool.Close()

	publisher, relay, closePublisher, err := buildEventPublisher(storage, cfg.kafkaBrokers, logger)
	if err != nil {
		return err
	}
	defer closePublisher()
	clock := system.Clock{}

	// readiness gates GET /readyz (ADR-0029 §graceful shutdown): the drain
	// gate, the catalogue warm-up and the Postgres + Kafka dependency
	// checks. SetNotReady is called as the FIRST step of the shutdown
	// sequence below, before the HTTP server itself stops accepting
	// connections, so a Kubernetes readinessProbe has a chance to observe
	// the flip and stop routing new traffic during the drain window.
	readiness := newReadiness(storage.pool.Ping, cfg.kafkaBrokers)

	wired, closeLookups, err := lookupSources(cfg, storage, releaseDeps{publisher: publisher, clock: clock}, logger)
	if err != nil {
		return err
	}
	defer closeLookups() // LIFO: interleaving, pack view, classification, before the pool

	// The material-flow-control edge (plan 05b): MATERIAL_FLOW_CONTROL_MODE
	// off (the default) builds nothing, so the use cases below are exactly
	// today's; http builds the client, the dispatcher and the consumer.
	transport, err := buildTransport(transportDeps{cfg: cfg.transport, storage: storage, publisher: publisher, clock: clock, brokers: cfg.kafkaBrokers, logger: logger})
	if err != nil {
		return err
	}
	defer transport.close()

	createTask, err := wireCreateTask(cfg.equipment, storage, publisher, transport.request, wired.layout, logger)
	if err != nil {
		return err
	}
	srv := newHTTPServer(storage, publisher, clock, metrics, wired.lookups, wired.interleaving.lookup, createTask, readiness, logger, getenv("HTTP_ADDR", ":8080"), buildWorkPlanningClient(logger, os.Getenv("WORK_PLANNING_A2A_URL")), transport.request, wired.claims, wired.equipment.sweep)

	// ApplyWorkReleased wraps the same CreateTask the HTTP surface uses,
	// plus the processed-events claim, inside ONE UnitOfWork — the
	// atomicity fix for the lost-WorkReleased bug (its own doc comment
	// has the full story). CreateTask.UnitOfWork is the SAME instance, so
	// its nested Execute joins the outer scope instead of opening a
	// second transaction.
	consumer, closeConsumer := wireWorkReleasedConsumer(cfg.kafkaBrokers, cfg.workReleasedGroup, &usecases.ApplyWorkReleased{
		CreateTask: createTask,
		Processed:  storage.processedEvents,
		Catalogue:  catalogue.catalogue,
		UnitOfWork: storage.uow,
		// The WorkReleased wire names a container, never a station (W0.3a).
		PickStation: cfg.transport.pickStation, CountTasks: cfg.countTasks,
	}, logger)
	defer closeConsumer()

	// The listener starts BEFORE the catalogue replay has caught up, so the
	// startup/liveness probes (/healthz) see a live process while /readyz
	// stays 503 until the replay is done; the WorkReleased consumer, which
	// needs the complete catalogue, starts only afterwards (ADR-0044).
	if err := serveWhileWarmingUp(srv, readiness, catalogue.wait, kafkacatalog.WaitReadyTimeout, logger); err != nil {
		return err
	}
	workReleasedDone := startWorkReleasedConsumer(consumer, consumerCtx, logger, cfg.kafkaBrokers)
	lc := startLookupConsumers(consumerCtx, logger, wired.classification, wired.interleaving, wired.packView, wired.layout, wired.equipment)
	// The MFC consumer and the transport dispatcher start only in http mode,
	// after the migrations (storage is open) and the catalogue replay.
	tr := transport.start(consumerCtx, logger)

	// The outbox relay (ADR 0020) runs alongside the HTTP server in the
	// same process, draining outbox_events onto both Kafka topics. It is
	// always on.
	stopRelay, relayDone := startRelay(relay, logger)
	defer stopRelay()

	return serveBackground(ctx, logger, srv, readiness, backgroundLoops{
		stopRelay: stopRelay, relayDone: relayDone, cancelConsumer: cancelConsumer,
		workReleased: workReleasedDone, lookups: lc, catalogue: catalogue.done, transport: tr, transportOn: transport.enabled(),
	})
}

// lookupSources wires the Kafka-sourced lookup adapters — classification,
// pack view, interleaving and, only while the equipment policy is shadow or
// on, the facility-layout and equipment copies — and the outbound lookups they
// feed. close is LIFO (layout, interleaving, pack view, classification), matching
// the per-adapter defers this extraction replaces; on error every source
// built so far is closed before returning (extracted from run for the
// 80-line function budget).
func lookupSources(cfg bootConfig, storage storageAdapters, rel releaseDeps, logger *slog.Logger) (lookupWirings, func(), error) {
	classification, err := buildClassification(cfg.classification, storage, cfg.kafkaBrokers, logger)
	if err != nil {
		return lookupWirings{}, nil, err
	}
	packView, err := buildPackView(cfg.packViewGroup, storage, cfg.kafkaBrokers, logger)
	if err != nil {
		classification.close()
		return lookupWirings{}, nil, err
	}
	interleaving, err := buildInterleaving(cfg.interleaving, storage, cfg.kafkaBrokers, logger)
	if err != nil {
		packView.close()
		classification.close()
		return lookupWirings{}, nil, err
	}
	layout, err := buildLayoutCopy(cfg.equipment, storage, cfg.kafkaBrokers, logger)
	if err != nil {
		interleaving.close()
		packView.close()
		classification.close()
		return lookupWirings{}, nil, err
	}
	equipment, claims, err := wireEquipmentCopy(cfg.equipment, storage, rel, cfg.kafkaBrokers, logger)
	if err != nil {
		layout.close()
		interleaving.close()
		packView.close()
		classification.close()
		return lookupWirings{}, nil, err
	}
	lookups := buildOutboundLookups(classification.lookup, packView.lookup, cfg.inventoryStorageURL, logger)
	close := func() {
		equipment.close()
		layout.close()
		interleaving.close()
		packView.close()       // after its loop stopped (LIFO), before the pool
		classification.close() // after its loop stopped (LIFO), before the pool
	}
	return lookupWirings{classification: classification, packView: packView, interleaving: interleaving, layout: layout, equipment: equipment, claims: claims, lookups: lookups}, close, nil
}

// lookupWirings bundles what lookupSources builds, so run can hand the
// pieces to the HTTP server and the lookup consumers.
type lookupWirings struct {
	classification classificationWiring
	packView       packViewWiring
	interleaving   interleavingWiring
	layout         layoutCopyWiring
	equipment      equipmentCopyWiring
	// claims is the equipment rule of the claim paths: the zero value (policy
	// off) unless the policy is shadow or on.
	claims  usecases.EquipmentClaims
	lookups outboundLookups
}

// newReadiness builds the /readyz gate: the drain gate plus a Postgres ping
// and a Kafka broker answering a topic-less metadata request (never topics:
// the broker auto-creates them on first write), cached 3s, bounded 2s. The
// ping is a parameter so the gate is testable without a pool.
func newReadiness(ping func(context.Context) error, brokers []string) *inboundhttp.Readiness {
	return inboundhttp.NewReadiness(inboundhttp.DefaultReadinessTTL, inboundhttp.DefaultReadinessTimeout,
		inboundhttp.Dependency{Name: "postgres", Check: ping},
		inboundhttp.Dependency{Name: "kafka", Check: outboundkafka.NewBrokerCheck(brokers).Check},
	)
}

// serveWhileWarmingUp starts the HTTP listener and, when waitReady is not
// nil (Kafka catalogue mode), holds readiness not-ready until waitReady
// returns within timeout (gap fix D24, ADR-0044). /healthz answers from
// the start, so the startup probe no longer has to cover the catalogue
// replay; /readyz answers 503 {"status":"not_ready"} until the replay has
// caught up, so no Service routes traffic to the pod before then. A replay
// that fails or times out is still a fatal boot error: the listener is shut
// down and the error returned.
func serveWhileWarmingUp(srv *http.Server, readiness *inboundhttp.Readiness, waitReady func(context.Context) error, timeout time.Duration, logger *slog.Logger) error {
	if waitReady != nil {
		readiness.StartWarmUp()
	}
	go serveHTTP(srv, logger, srv.Addr)
	if waitReady == nil {
		return nil
	}
	waitCtx, cancelWait := context.WithTimeout(context.Background(), timeout)
	defer cancelWait()
	if err := waitReady(waitCtx); err != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		return fmt.Errorf("process-path catalogue did not become ready within %s: %w", timeout, err)
	}
	readiness.FinishWarmUp()
	logger.Info("readiness: warm-up finished; /readyz now reports ready")
	return nil
}

// newHTTPServer builds the handler set and the HTTP server around it, with
// the idempotency pool bound (the real runtime always has one; only the unit
// tests build a server over test doubles without it).
func newHTTPServer(storage storageAdapters, publisher ports.EventPublisher, clock system.Clock, metrics *observability.Metrics, lookups outboundLookups, hintLookup ports.InterleavingHintLookup, createTask *usecases.CreateTask, readiness *inboundhttp.Readiness, logger *slog.Logger, httpAddr string, planning ports.WorkPlanning, transport *usecases.RequestTransport, equipment usecases.EquipmentClaims, waits *usecases.SweepEquipmentWaits) *http.Server {
	handlers := buildHandlers(storage, publisher, clock, metrics, lookups.classification, lookups.locationRole, hintLookup, createTask, readiness, logger, planning, transport, equipment)
	handlers.SweepEquipmentWaits = waits
	handlers.SealPackage.CaseLevels = lookups.cases
	if lookups.packs != nil {
		handlers.ConfirmPickScan = &usecases.ConfirmPickScan{Tasks: storage.taskRepo, Packs: lookups.packs, Publisher: publisher, Clock: clock, UnitOfWork: storage.uow}
	}
	if lookups.caseBreaker != nil {
		handlers.CompleteCaseBreak = &usecases.CompleteCaseBreak{Tasks: storage.taskRepo, Breaker: lookups.caseBreaker, Publisher: publisher, Clock: clock, Metrics: metricsPort(metrics), UnitOfWork: storage.uow}
	}
	router := inboundhttp.NewRouter(handlers, logger, inboundhttp.WithIdempotencyPool(storage.pool))
	return &http.Server{Addr: httpAddr, Handler: router, ReadHeaderTimeout: 5 * time.Second}
}

// serveHTTP runs the HTTP server, logging a failed ListenAndServe unless
// it is the expected ErrServerClosed of shutdown. Meant to be started
// with `go`.
func serveHTTP(srv *http.Server, logger *slog.Logger, addr string) {
	logger.Info("http server listening", "addr", addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Error("http server failed", "error", errdesc.Safe(err))
	}
}

// namedDone is a background loop and the channel closed when it returned.
type namedDone struct {
	name string
	done <-chan struct{}
}

// watchDone returns a channel that receives the name of every loop that
// returns. The loops only return when stopped or on an unrecoverable failure,
// so a value read while the service is serving means one died on its own.
func watchDone(loops ...namedDone) <-chan string {
	died := make(chan string, len(loops))
	for _, l := range loops {
		if l.done == nil {
			continue
		}
		go func() {
			<-l.done
			died <- l.name
		}()
	}
	return died
}
