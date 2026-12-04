package main

import (
	"context"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"

	inboundhttp "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/http"
)

// The graceful-shutdown order (plan 05b, Task 7, brief item 4): readiness
// flips first, the HTTP server drains, then the consumers, the transport
// dispatcher and the outbox relay stop, in that order, and the DB pool
// (a defer in run) closes last. The relay goes AFTER the consumers and the
// dispatcher so the events they committed while stopping are still
// published by its final pass.
func TestServeUntilSignal_ShutdownOrderIncludesTheTransportMembers(t *testing.T) {
	readiness := inboundhttp.NewReadiness(time.Second, time.Second)
	var mu sync.Mutex
	var order []string
	var readyWhenFirstStopped []bool
	stage := func(name string) shutdownStage {
		done := make(chan struct{})
		var once sync.Once
		return shutdownStage{name: name, done: done, stop: func() {
			once.Do(func() {
				mu.Lock()
				order = append(order, name)
				readyWhenFirstStopped = append(readyWhenFirstStopped, readiness.Ready())
				mu.Unlock()
				close(done)
			})
		}}
	}
	stages := []shutdownStage{stage("consumers"), stage("transport dispatcher"), stage("outbox relay")}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := serveUntilSignal(ctx, quietLogger(), &http.Server{}, readiness, stages)
	if err != nil {
		t.Fatalf("a requested stop must be clean, got %v", err)
	}
	if want := []string{"consumers", "transport dispatcher", "outbox relay"}; !reflect.DeepEqual(order, want) {
		t.Fatalf("shutdown order = %v, want %v", order, want)
	}
	for i, ready := range readyWhenFirstStopped {
		if ready {
			t.Errorf("stage %d was stopped while /readyz still answered ready: the flip must come first", i)
		}
	}
}

// A stage that never finishes is waited for only until the shared deadline,
// and a nil done channel (a member that is off) is skipped, not awaited.
func TestServeUntilSignal_AnOffMemberHasNoStageToWaitFor(t *testing.T) {
	stopped := make(chan struct{})
	stages := []shutdownStage{{name: "transport dispatcher", stop: func() { close(stopped) }, done: nil}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	if err := serveUntilSignal(ctx, quietLogger(), &http.Server{}, inboundhttp.NewReadiness(time.Second, time.Second), stages); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("a nil done channel must not be awaited")
	}
	select {
	case <-stopped:
	default:
		t.Fatal("the stage's stop must still run")
	}
}

func closedChan() <-chan struct{} { c := make(chan struct{}); close(c); return c }

func planNames(stages []shutdownStage) []string {
	var out []string
	for _, s := range stages {
		out = append(out, s.name)
	}
	return out
}

// run()'s real plan: the order is consumers, transport dispatcher, outbox
// relay, and the two transport members join the death watch (ADR-0057) only
// when the edge is on.
func TestBackgroundPlan_TransportMembersJoinTheOrderAndTheDeathWatch(t *testing.T) {
	bg := backgroundLoops{
		stopRelay: func() {}, cancelConsumer: func() {}, relayDone: closedChan(), workReleased: closedChan(), catalogue: closedChan(),
		lookups:     lookupConsumers{classification: closedChan(), interleaving: closedChan(), packView: closedChan()},
		transport:   transportRuntime{stopDispatcher: func() {}, dispatcherDone: closedChan(), consumerDone: closedChan()},
		transportOn: true,
	}
	stages, loops := bg.plan()
	if want := []string{"consumers", "transport dispatcher", "outbox relay"}; !reflect.DeepEqual(planNames(stages), want) {
		t.Fatalf("stage order = %v, want %v", planNames(stages), want)
	}
	watched := map[string]bool{}
	for _, l := range loops {
		watched[l.name] = true
	}
	for _, n := range []string{"transport dispatcher", "material-flow-control consumer", "outbox relay", "WorkReleased consumer"} {
		if !watched[n] {
			t.Errorf("%q must be watched for death", n)
		}
	}
	<-stages[0].done // the consumers stage waits for the MFC consumer too

	off := bg
	off.transportOn = false
	off.transport = transportRuntime{stopDispatcher: func() {}}
	offStages, offLoops := off.plan()
	for _, l := range offLoops {
		if l.name == "transport dispatcher" || l.name == "material-flow-control consumer" {
			t.Fatalf("mode off must not watch %q", l.name)
		}
	}
	if offStages[1].done != nil {
		t.Fatal("mode off: the dispatcher stage has nothing to wait for")
	}
	<-offStages[0].done // joins only the four existing consumers: a nil channel must not hang it
}
