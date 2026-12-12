//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
)

// M1 (plan 05b, tasks 7-8 review): a row committed while the relay sleeps
// (a consumer or the dispatcher finishing during shutdown) is published by
// the relay's final pass when its context is cancelled.
func TestOutboxRelay_FinalPassOnCancelPublishesTheLateRow(t *testing.T) {
	pool := outboxDB(t)
	sink := &recordingSink{}
	relay := postgres.NewOutboxRelay(pool, sink, nil, postgres.WithInterval(time.Minute))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- relay.Run(ctx) }()
	time.Sleep(300 * time.Millisecond) // the first (empty) pass is over; the relay sleeps
	id := insertRawOutboxRow(t, pool, "LateFromConsumer", "task-late")
	cancel()
	<-done
	if _, _, published := outboxAttempts(t, pool, id); !published {
		t.Fatal("row committed before the relay stop was not published: no final pass")
	}
}
