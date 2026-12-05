//go:build integration

package main

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/materialflow"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// The rows of the WCS e2e (plan 05b, task 9), one function each so the table in TestWCSTransport_RealFloor
// stays flat. Each binds the helpers to its own subtest (a Fatal ends THIS row).

func (r *wcsRun) wcsRow_row1(t *testing.T) {
	r.bind(t)
	f := r.f
	mark := f.endOffset(mfcTopic)
	tk := r.replenish("TOTE-R1", "ST1")
	r.issued = append(r.issued, tk)
	if tk.Status() != task.AwaitingContainer {
		t.Fatalf("a task whose container must come out of automated storage waits, status %s", tk.Status())
	}
	id := tk.RequestIDFor(1)
	acc := r.wait(tk, "the transport to be accepted", 30*time.Second, inState(task.TransportAccepted, task.TransportArrivedAtStation, task.TransportCompleted))
	if acc.Transport().OrderID == "" {
		t.Fatalf("an accepted transport carries the order id: %+v", acc.Transport())
	}
	done := r.wait(tk, "the container to arrive and the task to become available", 120*time.Second, func(x *task.Task) bool {
		return x.Status() == task.Pending && x.Transport().State != task.TransportRequested && x.Transport().State != task.TransportAccepted
	})
	facts := f.until(mfcTopic, mark, 60*time.Second, "TransportCompleted of "+id, func(fs []mfcFact) bool { return len(named(fs, id, "TransportCompleted")) == 1 })
	if len(named(facts, id, "TransportAccepted")) != 1 || len(named(facts, id, "ContainerArrivedAtStation")) != 1 {
		t.Fatalf("want one TransportAccepted and one ContainerArrivedAtStation for %s: %s", id, describe(facts))
	}
	if st := named(facts, id, "ContainerArrivedAtStation")[0].Data["station_id"]; st != "ST1" {
		t.Fatalf("arrival station = %v, want ST1", st)
	}
	if done.Transport().Attempt != 1 {
		t.Fatalf("one attempt expected, got %+v", done.Transport())
	}
	r.claim("ST1", "REPLENISH", tk)
}

func (r *wcsRun) wcsRow_row1b(t *testing.T) {
	r.bind(t)
	f := r.f
	mark := f.endOffset(mfcTopic)
	tk := r.replenish("TOTE-R2", forwardLocation)
	r.issued = append(r.issued, tk)
	id := tk.RequestIDFor(1)
	r.wait(tk, "the handoff transport to complete and release the task", 120*time.Second, func(x *task.Task) bool {
		return x.Status() == task.Pending && x.Transport().State == task.TransportCompleted
	})
	facts := f.until(mfcTopic, mark, 30*time.Second, "TransportCompleted of "+id, func(fs []mfcFact) bool { return len(named(fs, id, "TransportCompleted")) == 1 })
	if n := len(named(facts, id, "ContainerArrivedAtStation")); n != 0 {
		t.Fatalf("a handoff replenishment has no arrival fact, got %d", n)
	}
	r.claim("ST1", "REPLENISH", tk)
}

func (r *wcsRun) wcsRow_row2(t *testing.T) {
	r.bind(t)
	f := r.f
	mark := f.endOffset(mfcTopic)
	tk := r.pick("TOTE-P1", "ST1")
	r.issued = append(r.issued, tk)
	if tk.Status() != task.AwaitingContainer {
		t.Fatalf("status %s, want AwaitingContainer", tk.Status())
	}
	pickID := tk.RequestIDFor(1)
	r.wait(tk, "the container to arrive and the PICK transport to complete", 120*time.Second, func(x *task.Task) bool {
		return x.Status() == task.Pending && x.Transport().State == task.TransportCompleted
	})
	facts := f.until(mfcTopic, mark, 30*time.Second, "arrival and completion of "+pickID, func(fs []mfcFact) bool {
		return len(named(fs, pickID, "ContainerArrivedAtStation")) == 1 && len(named(fs, pickID, "TransportCompleted")) == 1
	})
	_ = facts
	r.claim("ST1", "PICK", tk)
	if code, resp, _ := r.e2e.do(t, http.MethodPost, fmt.Sprintf("/tasks/%s/scans", tk.Id()), "scan-"+string(tk.Id()), fmt.Sprintf(`{"stationId":"ST1","gtin":%q}`, wcsGTIN)); code != http.StatusOK {
		t.Fatalf("scan the picked each = %d %s", code, resp)
	}
	retMark := f.endOffset(mfcTopic)
	if code, resp, _ := r.e2e.do(t, http.MethodPost, fmt.Sprintf("/tasks/%s/completions", tk.Id()), "complete-"+string(tk.Id()), `{"stationId":"ST1"}`); code/100 != 2 {
		t.Fatalf("complete the PICK = %d %s", code, resp)
	}
	// The RETURN leg: a new id (attempt 2), source = the station id the pick was completed at (carry: the real MFC must accept it).
	retID := tk.RequestIDFor(2)
	r.wait(tk, "the RETURN transport to complete", 120*time.Second, func(x *task.Task) bool {
		return x.Transport().Attempt == 2 && x.Transport().State == task.TransportCompleted
	})
	rf := f.until(mfcTopic, retMark, 60*time.Second, "RETURN "+retID+" accepted and completed", func(fs []mfcFact) bool {
		return len(named(fs, retID, "TransportAccepted")) == 1 && len(named(fs, retID, "TransportCompleted")) == 1
	})
	_ = rf
	f.track("TOTE-P1", 30*time.Second, "IN_ASRS", asrsLocation)
	code, order := f.call(http.MethodGet, f.mfc+"/transport-requests/"+retID, nil, "")
	t.Logf("CARRY RETURN source=station id: real MFC accepted %s (GET %d, purpose/source/destination = %v/%v/%v)", retID, code, order["purpose"], order["source"], order["destination"])
}

func (r *wcsRun) wcsRow_row3(t *testing.T) {
	r.bind(t)
	f := r.f
	mark := f.endOffset(mfcTopic)
	tk := r.replenish("TOTE-U1", forwardLocation) // TOTE-U1 is not in the automation yet (a handoff: ST1 holds two totes, its buffer is full)
	r.issued = append(r.issued, tk)
	id1 := tk.RequestIDFor(1)
	id2 := tk.RequestIDFor(2)
	got := r.wait(tk, "attempt 2 to be minted after the 422 UNKNOWN_CONTAINER", 30*time.Second, func(x *task.Task) bool { return x.Transport().Attempt == 2 })
	t.Logf("attempt 1 refusal recorded: %q", got.Transport().Refusal)
	if code, rej := f.call(http.MethodGet, f.mfc+"/transport-requests/"+id1, nil, ""); code != http.StatusOK || rej["status"] != "REJECTED" || rej["reason"] != "UNKNOWN_CONTAINER" {
		t.Fatalf("MFC's view of %s = %d %v, want REJECTED UNKNOWN_CONTAINER (the rejected id stays rejected)", id1, code, rej)
	}
	f.putaway("TOTE-U1") // the container now exists, while attempt 2 waits out its backoff
	r.wait(tk, "the retried transport to complete", 150*time.Second, func(x *task.Task) bool {
		return x.Status() == task.Pending && x.Transport().State == task.TransportCompleted
	})
	final := r.wait(tk, "the task to be available", 60*time.Second, func(x *task.Task) bool { return x.Status() == task.Pending })
	if final.Transport().Attempt < 2 {
		t.Fatalf("transport %+v: the retry must be a later attempt", final.Transport())
	}
	facts := f.until(mfcTopic, mark, 30*time.Second, "the rejection of "+id1+" and an accepted later id", func(fs []mfcFact) bool {
		return len(named(fs, id1, "TransportRejected")) == 1 && len(named(fs, final.RequestIDFor(final.Transport().Attempt), "TransportAccepted")) == 1
	})
	if n := len(named(facts, id1, "TransportAccepted")); n != 0 {
		t.Fatalf("the rejected id %s was accepted later (%d): a rejected id must never be retried", id1, n)
	}
	if final.RequestIDFor(final.Transport().Attempt) == id1 || (final.Transport().Attempt == 2 && final.RequestIDFor(2) != id2) {
		t.Fatalf("unexpected id %s", final.RequestIDFor(final.Transport().Attempt))
	}
	r.claim("ST1", "REPLENISH", tk)
}

func (r *wcsRun) wcsRow_row4(t *testing.T) {
	r.bind(t)
	f := r.f
	mark := f.endOffset(mfcTopic)
	fmark := f.endOffset(fulfillmentTopic)
	tk := r.replenish("TOTE-D1", "NOWHERE-9")
	r.issued = append(r.issued, tk)
	id1 := tk.RequestIDFor(1)
	got := r.wait(tk, "the transport to fail for good", 60*time.Second, inState(task.TransportFailed, task.TransportRejected))
	t.Logf("real MFC answer to an unreachable destination: state %s refusal %q", got.Transport().State, got.Transport().Refusal)
	time.Sleep(3 * time.Second)
	after, _ := r.storage.taskRepo.FindById(r.ctx, tk.Id())
	if after.Transport().Attempt != 1 || after.Status() != task.AwaitingContainer {
		t.Fatalf("a destination-unreachable refusal must not retry: %+v status %s", after.Transport(), after.Status())
	}
	fs := f.until(fulfillmentTopic, fmark, 60*time.Second, "TaskTransportExhausted of "+string(tk.Id()), func(fs []mfcFact) bool {
		for _, x := range fs {
			if x.Type == "TaskTransportExhausted" && x.Data["task_id"] == string(tk.Id()) {
				return true
			}
		}
		return false
	})
	_ = fs
	mf := f.until(mfcTopic, mark, 30*time.Second, "the rejection of "+id1, func(fs []mfcFact) bool { return len(named(fs, id1, "TransportRejected")) == 1 })
	if d := named(mf, id1, "TransportRejected")[0].Data["reason"]; d != "DESTINATION_UNREACHABLE" {
		t.Fatalf("MFC's rejection reason for an unknown destination = %v, want DESTINATION_UNREACHABLE", d)
	}
}

func (r *wcsRun) wcsRow_carry_cancel(t *testing.T) {
	r.bind(t)
	f := r.f
	client := materialflow.NewClient(f.mfc, nil)
	due := time.Now().Add(time.Hour).UTC()
	ans, err := client.RequestTransport(r.ctx, ports.TransportRequest{RequestID: "cancel-c1", ContainerID: "TOTE-C1", Source: asrsLocation,
		Destination: forwardLocation, Purpose: ports.TransportPurposeReplenish, Priority: ports.TransportPriorityNormal, DueBy: due, IdempotencyKey: "cancel-c1"})
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	code, body := f.call(http.MethodPost, f.mfc+"/transport-requests/cancel-c1/cancellation", nil, "cancel-key-1")
	t.Logf("CARRY cancel: order %s; raw cancellation answer = %d %v", ans.OrderID, code, body)
	if code/100 == 2 {
		if body["transport_order_id"] == nil || body["transport_order_id"] == "" {
			t.Fatalf("the real MFC's cancellation %d carries NO transport_order_id: %v (the client would treat it as transient)", code, body)
		}
		if err := client.CancelTransport(r.ctx, "cancel-c1", "cancel-key-1"); err != nil {
			t.Fatalf("the client refuses the real MFC's replayed 2xx cancellation: %v", err)
		}
	}
}

func (r *wcsRun) wcsRow_row5(t *testing.T) {
	r.bind(t)
	f := r.f
	time.Sleep(3 * time.Second)
	end := f.endOffset(mfcTopic)
	all := f.readUntilOffset(mfcTopic, r.start, end)
	rows, err := r.storage.pool.Query(r.ctx, `SELECT id FROM transport_commands WHERE kind = 'REQUEST' ORDER BY seq`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		n++
		terminal := len(named(all, id, "TransportCompleted")) + len(named(all, id, "TransportFailed")) + len(named(all, id, "TransportRejected"))
		if terminal != 1 {
			t.Errorf("request id %s has %d terminal facts in this run's window: %s", id, terminal, describe(all))
		}
	}
	if n < len(r.issued) {
		t.Fatalf("expected at least %d REQUEST rows (one per task, plus retries and the RETURN leg), got %d", len(r.issued), n)
	}
}
