package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"
)

// transportPass is one dispatcher pass (usecases.DispatchTransport.RunOnce).
type transportPass interface {
	RunOnce(ctx context.Context) (int, error)
}

// transportPollInterval is MFC's D19 poll (200 ms): the safety net behind
// the after-commit kick.
const transportPollInterval = 200 * time.Millisecond

// transportErrorPause is how long the loop rests after a pass that failed
// and did no work, so a database outage logs once a second, not five times.
const transportErrorPause = time.Second

// transportKick is the dispatcher's wake-up (ports.TransportKicker). Its
// channel holds ONE pending wake-up: a kick that lands while a pass is
// running is kept and starts the next pass at once; further kicks coalesce;
// a sender never blocks.
type transportKick struct{ ch chan struct{} }

func newTransportKick() *transportKick { return &transportKick{ch: make(chan struct{}, 1)} }

// Kick wakes the dispatcher; it never blocks.
func (k *transportKick) Kick() {
	select {
	case k.ch <- struct{}{}:
	default:
	}
}

// wake is the channel the dispatcher waits on.
func (k *transportKick) wake() <-chan struct{} { return k.ch }

// runTransportDispatcher is the transport command loop (plan 05b, D10): it
// drains due rows, then waits for a kick, the poll or the stop. It returns
// only when ctx is cancelled and then closes done; a return while the
// service is meant to run is a dead loop (ADR-0057: watchDone takes the
// process down). A panic is deliberately NOT recovered: it ends the
// process, which the orchestrator restarts, instead of leaving AwaitingContainer
// tasks behind a silent dead dispatcher. Meant to be started with `go`.
func runTransportDispatcher(ctx context.Context, done chan<- struct{}, pass transportPass, kick <-chan struct{}, poll time.Duration, logger *slog.Logger) {
	defer close(done)
	logger.Info("transport dispatcher running", "poll", poll)
	for {
		pause := drainTransport(ctx, pass, logger)
		wait := time.NewTimer(max(poll, pause))
		select {
		case <-ctx.Done():
			wait.Stop()
			return
		case <-kick:
		case <-wait.C:
		}
		wait.Stop()
	}
}

// drainTransport runs passes while they find work. It returns a pause when
// the last pass failed without doing any.
func drainTransport(ctx context.Context, pass transportPass, logger *slog.Logger) time.Duration {
	for ctx.Err() == nil {
		n, err := pass.RunOnce(ctx)
		if err != nil && ctx.Err() == nil {
			logger.Error("transport dispatch pass failed", "processed", n, "error", errdesc.Safe(err))
		}
		if n == 0 {
			if err != nil {
				return transportErrorPause
			}
			return 0
		}
	}
	return 0
}
