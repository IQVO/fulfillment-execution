//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
	"github.com/claudioed/fulfillment-execution/internal/domain/workbatch"
)

// Guard against the deadlock window between a lease release and a CompleteTask
// (ADR 0076 decision 5). Every path that locks more than one task locks them
// in ascending task id and takes the batch row after the task rows, so the two
// can wait on each other in one direction only. The test runs a release and a
// completion over the same batch many times, in a stop order that makes the
// next member the LOWER id (the order that used to cross), with a pause after
// every task lock on both sides to widen the window, and requires ZERO
// deadlock aborts: not "aborted and retried", none.

const (
	clRounds     = 40
	clBatchTasks = 4
)

func TestCompleteTask_Postgres_AReleaseAndACompletionOverOneBatchNeverDeadlock(t *testing.T) {
	var deadlocks, completedRounds, releasedRounds int
	for round := 0; round < clRounds; round++ {
		t.Run(fmt.Sprintf("round-%02d", round), func(t *testing.T) {
			d, completed := runReleaseAgainstCompletion(t, round)
			deadlocks += d
			if completed {
				completedRounds++
			} else {
				releasedRounds++
			}
		})
	}
	if deadlocks != 0 {
		t.Fatalf("deadlock aborts observed: %d in %d rounds, want 0", deadlocks, clRounds)
	}
	t.Logf("rounds=%d deadlocks=0 completion won %d, release won %d", clRounds, completedRounds, releasedRounds)
}

// runReleaseAgainstCompletion plays one round and returns the deadlock aborts
// seen by either side and whether the completion won.
func runReleaseAgainstCompletion(t *testing.T, round int) (deadlocks int, completed bool) {
	t.Helper()
	s := newReleaseStack(t)
	s.signOn(t, "sess-1", lrUnit, "access:LIFT_HIGH")
	ids := make([]string, clBatchTasks)
	for i := range ids {
		ids[i] = fmt.Sprintf("t-%d", i+1)
		s.leased(t, ids[i], "access:LIFT_HIGH")
	}
	// Stop order is descending by id: the first stop has the HIGHEST id and its
	// next member the lowest remaining one.
	members := make([]workbatch.Member, 0, clBatchTasks)
	for i := len(ids) - 1; i >= 0; i-- {
		members = append(members, workbatch.Member{TaskId: shared.TaskId(ids[i]), Cpt: s.clock.t.Add(time.Hour),
			FromBin: "WH1-A-01-01-01-06-01", Rank: len(ids) - i})
	}
	b, err := workbatch.Form("b-1", lrStation, 8, s.clock.t.Add(time.Hour), members, s.clock.t)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.batches.Save(context.Background(), b); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	note := func(err error) {
		if isDeadlock(err) {
			mu.Lock()
			deadlocks++
			mu.Unlock()
		}
	}
	pause := func(id shared.TaskId, err error) error {
		note(err)
		time.Sleep(time.Duration(1+round%3) * time.Millisecond) // widen the window after each held lock
		return err
	}
	s.release.Tasks = lockHook{TaskRepo: s.tasks, afterLock: pause}
	complete := &usecases.CompleteTask{Tasks: lockHook{TaskRepo: s.tasks, afterLock: pause}, Publisher: s.pub,
		Clock: s.clock, UnitOfWork: s.uow, Batches: s.batches}

	start := make(chan struct{})
	var wg sync.WaitGroup
	var applyErr, completeErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		applyErr = s.apply.Execute(context.Background(), s.signOffRequest("off-1", "sess-1", lrUnit))
		note(applyErr)
	}()
	go func() {
		defer wg.Done()
		<-start
		if round%2 == 1 {
			time.Sleep(time.Millisecond) // both orders of arrival
		}
		completeErr = complete.Execute(context.Background(), shared.TaskId(ids[len(ids)-1]), lrStation)
		note(completeErr)
	}()
	close(start)
	wg.Wait()

	if applyErr != nil && !isDeadlock(applyErr) {
		t.Fatalf("the release failed: %v", applyErr)
	}
	if completeErr != nil && !isDeadlock(completeErr) && !errors.Is(completeErr, task.ErrNotClaimed) {
		t.Fatalf("the completion failed: %v", completeErr)
	}
	if deadlocks > 0 {
		return deadlocks, completeErr == nil
	}
	return 0, checkRoundOutcome(t, s, ids, completeErr)
}

// checkRoundOutcome holds the committed state to one of the two consistent ends
// and returns whether the completion won.
func checkRoundOutcome(t *testing.T, s *releaseStack, ids []string, completeErr error) bool {
	t.Helper()
	first := ids[len(ids)-1]
	released := s.rows(t, outboundkafka.Topic, typeLeaseReleased)
	done := s.rows(t, outboundkafka.Topic, "com.warehouse.wes.fulfillment-execution.task.TaskCompleted")
	if completeErr == nil { // the completion committed first: the first stop is Completed, every other task released
		if got := s.taskState(t, first).Status(); got != task.Completed || released != len(ids)-1 || done != 1 {
			t.Fatalf("completion won: %s=%s released=%d completed=%d", first, got, released, done)
		}
		return true
	}
	for _, id := range ids { // the release committed first: nothing completed, everything released
		if got := s.taskState(t, id).Status(); got != task.Pending {
			t.Fatalf("release won: %s=%s, want Pending", id, got)
		}
	}
	if released != len(ids) || done != 0 {
		t.Fatalf("release won: released=%d completed=%d", released, done)
	}
	return false
}
