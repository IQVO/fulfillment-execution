package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	inboundhttp "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/http"
)

// shutdownStage is one member of the graceful stop that runs after the HTTP
// server has drained: stop asks it to finish, done is closed once it has.
// A nil done is a member that is not running (mode off): its stop still runs
// and nothing is awaited.
type shutdownStage struct {
	name string
	stop context.CancelFunc
	done <-chan struct{}
}

// serveUntilSignal blocks until SIGINT/SIGTERM, ctx cancellation or one of
// the loops returning on its own, then stops everything and returns. A loop
// that died on its own is returned as an error so the process exits non-zero
// and the orchestrator restarts it, instead of sitting "alive" with a dead
// consumer, dispatcher or relay.
//
// Graceful shutdown (ADR-0029 §graceful shutdown, extended by plan 05b),
// in order:
//
//  1. Flip readiness to not-ready FIRST, so a Kubernetes readinessProbe has a
//     window to stop routing new traffic before the listener closes.
//  2. Stop accepting HTTP connections and drain in-flight requests, bounded
//     by the shared 10 s shutdownCtx.
//  3. Each stage in the order given, each waited for (bounded by the same
//     deadline) before the next starts: run passes the Kafka consumers, then
//     the transport dispatcher, then the outbox relay. The relay goes LAST
//     of the three so the events the consumers and the dispatcher committed
//     while stopping are still published by its final pass (one RelayOnce after its
//     cancellation, bounded at 3 s).
//  4. Only THEN do run's deferred Close calls and, last of all, the DB pool
//     close (registered earlier, so by LIFO order they run after every
//     goroutine above has stopped touching them).
func serveUntilSignal(ctx context.Context, logger *slog.Logger, srv *http.Server, readiness *inboundhttp.Readiness, stages []shutdownStage, loops ...namedDone) error {
	sigCtx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	died := watchDone(loops...)
	var dead error
	select {
	case <-sigCtx.Done():
	case name := <-died:
		dead = fmt.Errorf("%s stopped unexpectedly: exiting so the orchestrator restarts the service", name)
		logger.Error("a background loop stopped on its own; shutting down", "loop", name)
	}

	readiness.SetNotReady()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := srv.Shutdown(shutdownCtx)

	for _, st := range stages {
		st.stop()
		if st.done == nil {
			continue
		}
		select {
		case <-st.done:
		case <-shutdownCtx.Done():
			logger.Warn("a background stage did not stop before the shutdown deadline", "stage", st.name)
		}
	}
	return errors.Join(dead, err)
}

// backgroundLoops is every loop run started, as serveBackground needs them.
type backgroundLoops struct {
	stopRelay      context.CancelFunc
	relayDone      <-chan struct{}
	cancelConsumer context.CancelFunc
	workReleased   <-chan struct{}
	lookups        lookupConsumers
	catalogue      <-chan struct{}
	transport      transportRuntime
	// transportOn is false in MATERIAL_FLOW_CONTROL_MODE=off: the transport
	// members are then neither watched nor awaited (their channels are nil).
	transportOn bool
}

// plan lists the loops to watch (one dying ends the process, ADR-0057) and
// the stages to stop, in the documented order: consumers, transport
// dispatcher, outbox relay.
func (bg backgroundLoops) plan() ([]shutdownStage, []namedDone) {
	consumers := []<-chan struct{}{bg.workReleased, bg.lookups.classification, bg.lookups.interleaving, bg.lookups.packView}
	loops := []namedDone{
		{"outbox relay", bg.relayDone},
		{"WorkReleased consumer", bg.workReleased},
		{"product classification consumer", bg.lookups.classification},
		{"interleaving hint consumer", bg.lookups.interleaving},
		{"pack level consumer", bg.lookups.packView},
		{"process-path catalogue consumer", bg.catalogue},
	}
	if bg.lookups.layout != nil {
		consumers = append(consumers, bg.lookups.layout)
		loops = append(loops, namedDone{"facility-layout consumer", bg.lookups.layout})
	}
	if bg.lookups.equipment != nil {
		consumers = append(consumers, bg.lookups.equipment)
		loops = append(loops, namedDone{"equipment consumer", bg.lookups.equipment})
	}
	if bg.transportOn {
		consumers = append(consumers, bg.transport.consumerDone)
		loops = append(loops, namedDone{"material-flow-control consumer", bg.transport.consumerDone}, namedDone{"transport dispatcher", bg.transport.dispatcherDone})
	}
	return []shutdownStage{
		{"consumers", bg.cancelConsumer, joinDone(consumers...)},
		{"transport dispatcher", bg.transport.stopDispatcher, bg.transport.dispatcherDone},
		{"outbox relay", bg.stopRelay, bg.relayDone},
	}, loops
}

// serveBackground runs serveUntilSignal over bg's plan.
func serveBackground(ctx context.Context, logger *slog.Logger, srv *http.Server, readiness *inboundhttp.Readiness, bg backgroundLoops) error {
	stages, loops := bg.plan()
	return serveUntilSignal(ctx, logger, srv, readiness, stages, loops...)
}
