package http_test

import (
	"context"
	"encoding/json"
	stdhttp "net/http"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

func getByOrderRef(t *testing.T, srv stdhttp.Handler, orderRef string) []map[string]any {
	t.Helper()
	rec := doJSON(t, srv, stdhttp.MethodGet, "/tasks?orderRef="+orderRef, nil)
	if rec.Code != stdhttp.StatusOK {
		t.Fatalf("GET /tasks: %d %s", rec.Code, rec.Body.String())
	}
	var page struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return page.Items
}

// The read model carries the transport block of a task that engaged the WCS
// path (plan 05b D13), and omits it entirely for every other task: additive
// JSON for tolerant readers.
func TestGetTasks_SerializesTheTransportBlockOnlyWhenEngaged(t *testing.T) {
	srv, tasks, _, _, clock := newTestServer()
	cpt := shared.NewCPT(clock.Now().Add(time.Hour))
	engaged := task.New("tk-1", task.Pick, cpt, "ord-t", shared.NewCapabilitySet("pick"), false, false).
		WithTransport(task.Transport{ContainerID: "LPN-1", Attempt: 2, OrderID: "TO-9", State: task.TransportRejected, Refusal: "CONTAINER_BUSY"})
	plain := task.New("tk-2", task.Pick, cpt, "ord-p", shared.NewCapabilitySet("pick"), false, false)
	for _, tk := range []*task.Task{engaged, plain} {
		if err := tasks.Save(context.Background(), tk); err != nil {
			t.Fatal(err)
		}
	}

	items := getByOrderRef(t, srv, "ord-t")
	if len(items) != 1 {
		t.Fatalf("items = %v", items)
	}
	tr, ok := items[0]["transport"].(map[string]any)
	if !ok {
		t.Fatalf("no transport object: %v", items[0])
	}
	want := map[string]any{"containerId": "LPN-1", "attempt": float64(2), "requestId": "tk-1-attempt-2", "orderId": "TO-9", "state": "Rejected", "refusal": "CONTAINER_BUSY"}
	if len(tr) != len(want) {
		t.Fatalf("transport = %v, want exactly %v", tr, want)
	}
	for k, v := range want {
		if tr[k] != v {
			t.Errorf("transport.%s = %v, want %v", k, tr[k], v)
		}
	}

	if _, has := getByOrderRef(t, srv, "ord-p")[0]["transport"]; has {
		t.Fatal("a task without transport must omit the transport block entirely")
	}
}

// AwaitingContainer is a status like any other on the wire.
func TestGetTasks_ShowsAwaitingContainerStatus(t *testing.T) {
	srv, tasks, _, _, clock := newTestServer()
	tk := task.New("tk-1", task.Pick, shared.NewCPT(clock.Now().Add(time.Hour)), "ord-a", shared.NewCapabilitySet("pick"), false, false)
	if err := tk.MarkTransportRequested("LPN-1", clock.Now()); err != nil {
		t.Fatal(err)
	}
	if err := tk.EnterAwaitingContainer(); err != nil {
		t.Fatal(err)
	}
	if err := tasks.Save(context.Background(), tk); err != nil {
		t.Fatal(err)
	}
	items := getByOrderRef(t, srv, "ord-a")
	if items[0]["status"] != "AwaitingContainer" {
		t.Fatalf("status = %v", items[0]["status"])
	}
	if items[0]["transport"].(map[string]any)["state"] != "Requested" {
		t.Fatalf("transport = %v", items[0]["transport"])
	}
}
