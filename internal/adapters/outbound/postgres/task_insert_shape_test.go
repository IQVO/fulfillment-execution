package postgres

import (
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// TestTaskInsert_ArgsMatchColumnsAndPlaceholders pins the upsert's shape:
// taskColumns, taskInsertSQL's placeholders and taskInsertArgs must agree
// one-to-one, in order. A drift here surfaces only at integration time as
// pgx's "mismatched param and argument count" (the statement describes N
// parameters while the call carries M arguments), so it is pinned cheaply
// here instead.
func TestTaskInsert_ArgsMatchColumnsAndPlaceholders(t *testing.T) {
	cpt := shared.NewCPT(time.Now().Add(time.Hour).Truncate(time.Microsecond))
	tk := task.New(shared.TaskId("shape"), task.Pick, cpt, "order-1", shared.NewCapabilitySet("pick"), true, true)

	cols := strings.Split(taskColumns, ",")
	for i := range cols {
		cols[i] = strings.TrimSpace(cols[i])
	}

	args := taskInsertArgs(tk)
	if len(args) != len(cols) {
		t.Fatalf("taskInsertArgs gives %d args, taskColumns has %d columns", len(args), len(cols))
	}

	seen := map[int]bool{}
	for _, m := range regexp.MustCompile(`\$(\d+)`).FindAllStringSubmatch(taskInsertSQL, -1) {
		n, err := strconv.Atoi(m[1])
		if err != nil || n < 1 || n > len(cols) {
			t.Fatalf("taskInsertSQL references $%s, out of range 1..%d", m[1], len(cols))
		}
		seen[n] = true
	}
	if len(seen) != len(cols) {
		t.Fatalf("taskInsertSQL has %d distinct placeholders, want %d", len(seen), len(cols))
	}
}

// TestTaskInsert_TransportTail pins migration 0029's block: the seven
// transport columns come just before the two equipment wait columns that close taskColumns, each is written by the upsert's UPDATE
// branch too (a column missing there would silently keep its first value),
// and the argument order matches the column order.
func TestTaskInsert_TransportTail(t *testing.T) {
	cpt := shared.NewCPT(time.Now().Add(time.Hour).Truncate(time.Microsecond))
	tk := task.New(shared.TaskId("shape"), task.Pick, cpt, "order-1", shared.NewCapabilitySet("pick"), false, false).
		WithTransport(task.Transport{ContainerID: "LPN-1", Attempt: 3, OrderID: "TO-1", State: task.TransportRejected, Refusal: "CONTAINER_BUSY", LegBase: 2})

	cols := strings.Split(taskColumns, ",")
	for i := range cols {
		cols[i] = strings.TrimSpace(cols[i])
	}
	tail := []string{"container_id", "transport_attempt", "transport_request_id", "transport_order_id", "transport_state", "transport_refusal", "transport_leg_base"}
	if len(cols) != 58 {
		t.Fatalf("taskColumns has %d columns, want 58", len(cols))
	}
	args := taskInsertArgs(tk)
	for i, name := range tail {
		if cols[49+i] != name {
			t.Fatalf("column %d = %q, want %q", 50+i, cols[49+i], name)
		}
		if !strings.Contains(taskInsertSQL, name+" = EXCLUDED."+name) {
			t.Errorf("the upsert does not update %s on conflict", name)
		}
	}
	want := []any{"LPN-1", 3, "shape-attempt-3", "TO-1", "Rejected", "CONTAINER_BUSY", 2}
	for i, w := range want {
		got := args[49+i]
		if p, ok := got.(*string); ok {
			got = *p
		}
		if got != w {
			t.Errorf("argument %d = %v, want %v", 50+i, got, w)
		}
	}
}

// TestTaskInsert_EquipmentWaitTail pins migration 0033's block: the two
// equipment wait columns close taskColumns, the upsert updates both on
// conflict, and the arguments carry the episode in that order.
func TestTaskInsert_EquipmentWaitTail(t *testing.T) {
	since := time.Date(2026, 12, 26, 9, 0, 0, 0, time.UTC)
	reported := since.Add(5 * time.Minute)
	tk := task.New(shared.TaskId("shape"), task.Pick, shared.NewCPT(since.Add(time.Hour)), "order-1",
		shared.NewCapabilitySet("pick", "access:LIFT_HIGH"), false, false).WithEquipmentWait(&since, &reported)
	cols := strings.Split(taskColumns, ",")
	for i := range cols {
		cols[i] = strings.TrimSpace(cols[i])
	}
	if got := cols[len(cols)-2:]; got[0] != "equipment_wait_since" || got[1] != "equipment_wait_reported_at" {
		t.Fatalf("taskColumns must end with the equipment wait columns, got %v", got)
	}
	for _, name := range []string{"equipment_wait_since", "equipment_wait_reported_at"} {
		if !strings.Contains(taskInsertSQL, name+" = EXCLUDED."+name) {
			t.Errorf("the upsert does not update %s on conflict", name)
		}
	}
	args := taskInsertArgs(tk)
	if got, ok := args[len(args)-2].(*time.Time); !ok || !got.Equal(since) {
		t.Errorf("second to last argument = %v, want since %v", args[len(args)-2], since)
	}
	if got, ok := args[len(args)-1].(*time.Time); !ok || !got.Equal(reported) {
		t.Errorf("last argument = %v, want reported %v", args[len(args)-1], reported)
	}
}
