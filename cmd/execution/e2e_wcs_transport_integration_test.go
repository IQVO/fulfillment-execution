//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	inboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/system"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// Plan 05b Task 9, decision D12: the rows of the WCS e2e. fulfillment-execution (the service under test) runs
// IN-PROCESS through its real entry point (run(): consumer, dispatcher, relay, HTTP) with
// MATERIAL_FLOW_CONTROL_MODE=http against the REAL released material-flow-control, asrs-control,
// amr-fleet-control and equipment-emulator images (e2e_wcs_floor_integration_test.go).
//
// Most tasks are created through the use-case seam: the WorkReleased consumer fills a TransportInput only for a PICK
// whose pick.container_id is on the wire (W0.3a; the REPLENISH container id has no wire source yet, P5b-R3), so the
// e2e hands CreateTask the TransportInput (container id, station, explicit REPLENISH destination) itself,
// through a second CreateTask built by the same buildTransport/newCreateTask the service uses, on its own pool
// to the service's database. Everything after the commit (dispatcher, REST client, consumer, inbox, outbox
// relay) is the running service's.
//
// Not in this e2e: the cancel path (there is no task-cancel use case, Task 7 carry), and the RETURN leg's own
// retry budget beyond what BDD pins (forcing three RETURN refusals on the real floor is not cheap). Every fact
// wait is positional: a mark taken before the stimulus (ruling P4-R19).

// wcsRetryBackoff: 40 s between attempts, so a tote that does not exist yet can be put away while attempt 2 waits.
const wcsRetryBackoff = "40s,40s"

type wcsRun struct {
	t       *testing.T
	f       *wcsFloor
	e2e     e2eEnv
	storage storageAdapters
	create  *usecases.CreateTask
	seq     int
	ctx     context.Context
	start   int64        // the MFC topic's end before this run's first stimulus
	issued  []*task.Task // every task of this run, for the one-outcome row
}

// startWCSRun boots the service in http mode on the floor, plus the seam.
func startWCSRun(t *testing.T, f *wcsFloor) *wcsRun {
	t.Helper()
	ctx := context.Background()
	e2e := e2eEnv{dsn: f.newDB("fe", false), brokers: f.brokers, addr: freeAddr(t), dir: t.TempDir()}
	if err := os.WriteFile(e2e.dir+"/process-paths.yaml", []byte(processPaths), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MATERIAL_FLOW_CONTROL_MODE", "http")
	t.Setenv("MATERIAL_FLOW_CONTROL_BASE_URL", f.mfc)
	t.Setenv("MATERIAL_FLOW_CONTROL_CONSUMER_GROUP", fmt.Sprintf("fe-wcs-e2e-%d", time.Now().UnixNano()))
	t.Setenv("MATERIAL_FLOW_CONTROL_PICK_STATION", "ST1")
	t.Setenv("TRANSPORT_RETRY_BACKOFF", wcsRetryBackoff)
	r := &wcsRun{t: t, f: f, e2e: e2e, ctx: ctx, start: f.endOffset(mfcTopic)}
	startService(t, ctx, e2e)

	// The seam: the service's own wiring, built a second time over a second pool on the same database.
	storage, err := openStorage(ctx, quietLogger(), e2e.dsn, e2e.dsn, "../../migrations")
	if err != nil {
		t.Fatalf("openStorage (seam): %v", err)
	}
	t.Cleanup(storage.pool.Close)
	publisher, _, closePub, err := buildEventPublisher(storage, e2e.brokers, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closePub)
	cfg, err := parseTransportBootConfig(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	// Only the REQUEST side of the wiring, never buildTransport: that would also build a SECOND consumer on the
	// service's consumer group (kafka-go joins the group when the reader is built), and the one partition of the
	// MFC topic would go to a member nobody reads. The running service owns the consumer and the dispatcher.
	request := &usecases.RequestTransport{Commands: storage.transportCommands, Config: cfg.config}
	r.storage = storage
	r.create = newCreateTask(storage, publisher, request)
	r.feedPackView(e2e)
	return r
}

// bind points the helpers at the running subtest, so a Fatal ends THIS row and not the whole floor test;
// a failed row dumps what the real material-flow-control published and answered meanwhile.
func (r *wcsRun) bind(t *testing.T) {
	t.Helper()
	r.t, r.f.t = t, t
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		end := r.f.endOffset(mfcTopic)
		fmt.Fprintf(os.Stderr, "===== MFC topic facts of this run (offsets %d..%d) =====\n", r.start, end)
		for _, x := range r.f.factsBetween(mfcTopic, r.start, end) {
			fmt.Fprintf(os.Stderr, "%d %s subject=%s data=%v\n", x.Offset, x.Type, x.Subject, x.Data)
		}
		fmt.Fprintf(os.Stderr, "===== end MFC topic facts =====\n")
	})
}

// wcsGTIN is the EACH pack of SKU-1 the PICK row scans: the pick scan resolves a GTIN through the local pack
// view, which product-master's ProductPackLevelDeclared fact feeds.
const wcsGTIN = "04006381333931"

func (r *wcsRun) feedPackView(e2e e2eEnv) {
	r.t.Helper()
	declared := kafkago.Message{Key: []byte("SKU-1"), Value: cloudEventBytes(r.t, "ce-wcs-pack-1", "/warehouse/product-master",
		inboundkafka.TypeProductPackLevelDeclared, "SKU-1", "urn:warehouse:product-master:events:ProductPackLevelDeclared:v1",
		map[string]any{"sku": "SKU-1", "level": "EACH", "gtin": wcsGTIN, "units_per_pack": 1, "effective_from": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339), "version": 1})}
	var n int
	publishUntil(r.t, r.ctx, producer(r.t, e2e, inboundkafka.ProductMasterTopic), declared, "ProductPackLevelDeclared in pack_view", func() bool {
		return r.storage.pool != nil && r.storage.pool.QueryRow(r.ctx, `SELECT count(*) FROM pack_view WHERE gtin = $1`, wcsGTIN).Scan(&n) == nil && n == 1
	})
}

func (r *wcsRun) ref(prefix string) string {
	r.seq++
	return fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano()%1_000_000, r.seq)
}

func (r *wcsRun) replenish(container, destination string) *task.Task {
	r.t.Helper()
	move, err := task.NewReplenishmentMove(r.ref("req"), "SKU-1", asrsBin, "WH1-FWD-AMB-A01-01-01-A", 24, "NORMAL")
	if err != nil {
		r.t.Fatal(err)
	}
	tk, err := r.create.ExecuteReplenishmentFor(r.ctx, shared.NewCPT(time.Now().Add(time.Hour)), shared.OrderRef(r.ref("replenish")),
		shared.NewCapabilitySet("replenish"), move, usecases.TransportInput{ContainerID: container, Destination: destination})
	if err != nil {
		r.t.Fatalf("create REPLENISH: %v", err)
	}
	return tk
}

func (r *wcsRun) pick(container, station string) *task.Task {
	r.t.Helper()
	plan, err := task.NewPickPlan("SKU-1", 1, "EACH", "WH1", asrsBin)
	if err != nil {
		r.t.Fatal(err)
	}
	tk, err := r.create.ExecuteReleaseWithPickAtSiteFor(r.ctx, task.Pick, shared.NewCPT(time.Now().Add(time.Hour)), shared.OrderRef(r.ref("order")),
		shared.NewCapabilitySet("pick"), false, false, "", 0, nil, &plan, "WH1", usecases.TransportInput{ContainerID: container, Station: station})
	if err != nil {
		r.t.Fatalf("create PICK: %v", err)
	}
	return tk
}

// wait polls the task row (the service's own Postgres) until cond holds.
func (r *wcsRun) wait(tk *task.Task, what string, timeout time.Duration, cond func(*task.Task) bool) *task.Task {
	r.t.Helper()
	var last *task.Task
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		got, err := r.storage.taskRepo.FindById(r.ctx, tk.Id())
		if err == nil && got != nil {
			last = got
			if cond(got) {
				return got
			}
		}
	}
	if last != nil {
		r.t.Fatalf("task %s: %s did not happen within %s; last seen status %s transport %+v", tk.Id(), what, timeout, last.Status(), last.Transport())
	}
	r.t.Fatalf("task %s: %s did not happen within %s (task unreadable)", tk.Id(), what, timeout)
	return nil
}

func inState(states ...task.TransportState) func(*task.Task) bool {
	return func(t *task.Task) bool {
		for _, s := range states {
			if t.Transport().State == s {
				return true
			}
		}
		return false
	}
}

func (r *wcsRun) registerStation(id string, caps ...string) {
	r.t.Helper()
	b, _ := json.Marshal(map[string]any{"stationId": id, "capabilities": caps})
	if code, resp, _ := r.e2e.do(r.t, http.MethodPost, "/stations", "station-"+id, string(b)); code != http.StatusCreated {
		r.t.Fatalf("register station %s = %d %s", id, code, resp)
	}
	// Work is claimed only at a checked-in station (ADR 0071, on by default).
	in, _ := json.Marshal(map[string]any{"occupantId": "assoc-" + id})
	if code, resp, _ := r.e2e.do(r.t, http.MethodPost, "/stations/"+id+"/check-ins", "check-in-"+id, string(in)); code != http.StatusOK {
		r.t.Fatalf("check in at station %s = %d %s", id, code, resp)
	}
}

// claim asks for the next task of a type and requires it to be the given task (every other transport task is
// still AwaitingContainer, so a wrong claim means the status filter leaked).
func (r *wcsRun) claim(station, taskType string, want *task.Task) {
	r.t.Helper()
	code, body, _ := r.e2e.do(r.t, http.MethodPost, "/stations/"+station+"/task-claims", "claim-"+string(want.Id()), fmt.Sprintf(`{"taskType":%q}`, taskType))
	if code != http.StatusOK || !strings.Contains(body, string(want.Id())) {
		r.t.Fatalf("claim %s at %s = %d %s, want 200 with task %s", taskType, station, code, body, want.Id())
	}
}

// ---- MFC facts (positional) ------------------------------------------------------------------------------

type mfcFact struct {
	Offset  int64
	Type    string // the short name: TransportAccepted ...
	Subject string
	Data    map[string]any
}

func (f *wcsFloor) endOffset(topic string) int64 {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := kafkago.DialLeader(ctx, "tcp", f.brokers[0], topic, 0)
	if err != nil {
		f.t.Fatalf("dial the leader of %s/0: %v", topic, err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	end, err := conn.ReadLastOffset()
	if err != nil {
		f.t.Fatalf("end offset of %s: %v", topic, err)
	}
	return end
}

// readFrom reads topic partition 0 from offset from until cond(read so far) holds, or fails after timeout.
// A record that is not a CloudEvent (the DLQ row's poison) is skipped.
func (f *wcsFloor) readFrom(topic string, from int64, timeout time.Duration, cond func([]mfcFact) bool) []mfcFact {
	f.t.Helper()
	rd := kafkago.NewReader(kafkago.ReaderConfig{Brokers: f.brokers, Topic: topic, Partition: 0, MinBytes: 1, MaxBytes: 1 << 20})
	defer func() { _ = rd.Close() }()
	if err := rd.SetOffset(from); err != nil {
		f.t.Fatalf("seek %s to %d: %v", topic, from, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var out []mfcFact
	for !cond(out) {
		m, err := rd.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				f.t.Fatalf("read %s from offset %d: the condition never held within %s; facts read: %s", topic, from, timeout, describe(out))
			}
			time.Sleep(200 * time.Millisecond) // topic not there yet / leader moving
			continue
		}
		var ev struct {
			Type    string         `json:"type"`
			Subject string         `json:"subject"`
			Data    map[string]any `json:"data"`
		}
		if json.Unmarshal(m.Value, &ev) != nil {
			continue
		}
		out = append(out, mfcFact{Offset: m.Offset, Type: ev.Type[strings.LastIndex(ev.Type, ".")+1:], Subject: ev.Subject, Data: ev.Data})
	}
	return out
}

func describe(fs []mfcFact) string {
	var parts []string
	for _, x := range fs {
		parts = append(parts, fmt.Sprintf("%s(%s %v)", x.Type, x.Subject, x.Data["transport_request_id"]))
	}
	return strings.Join(parts, ", ")
}

// named: the facts of one request id and type.
func named(fs []mfcFact, requestID, typ string) []mfcFact {
	var out []mfcFact
	for _, x := range fs {
		if x.Type == typ && (x.Data["transport_request_id"] == requestID || x.Subject == requestID) {
			out = append(out, x)
		}
	}
	return out
}

func (f *wcsFloor) until(topic string, from int64, timeout time.Duration, what string, ok func([]mfcFact) bool) []mfcFact {
	f.t.Helper()
	f.t.Logf("waiting (positional from offset %d) for %s", from, what)
	return f.readFrom(topic, from, timeout, ok)
}

// ---- the rows --------------------------------------------------------------------------------------------

func TestWCSTransport_RealFloor(t *testing.T) {
	f := startWCSFloor(t)
	f.putaway("TOTE-R1", "TOTE-R2", "TOTE-P1", "TOTE-D1", "TOTE-C1", "TOTE-W1")
	r := startWCSRun(t, f)
	r.registerStation("ST1", "pick", "replenish")
	rows := []struct {
		name string
		run  func(*testing.T)
	}{
		{"row1_replenish_to_a_station_waits_for_the_arrival_fact", r.wcsRow_row1},
		{"row1b_replenish_to_a_handoff_completes_on_TransportCompleted_without_an_arrival", r.wcsRow_row1b},
		{"row2_goods_to_person_pick_then_the_return_leg", r.wcsRow_row2},
		{"row2b_wire_pick_with_a_container_id_engages_the_transport", r.wcsRow_wire_pick},
		{"row3_unknown_container_is_refused_and_attempt_2_mints_a_new_id", r.wcsRow_row3},
		{"row4_destination_unreachable_never_retries_and_escalates", r.wcsRow_row4},
		{"carry_cancel_2xx_carries_transport_order_id", r.wcsRow_carry_cancel},
		{"row6_poison_record_is_dead_lettered_and_the_dlq_topic_is_auto_created", r.wcsRow_dlq},
		{"row5_exactly_one_terminal_fact_per_request_id", r.wcsRow_row5},
	}
	for _, row := range rows {
		t.Run(row.name, row.run)
	}
}

// factsBetween is readUntilOffset that never fails the test (diagnostics).
func (f *wcsFloor) factsBetween(topic string, from, end int64) []mfcFact {
	rd := kafkago.NewReader(kafkago.ReaderConfig{Brokers: f.brokers, Topic: topic, Partition: 0, MinBytes: 1, MaxBytes: 1 << 20})
	defer func() { _ = rd.Close() }()
	_ = rd.SetOffset(from)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var out []mfcFact
	for from+int64(len(out)) < end {
		m, err := rd.ReadMessage(ctx)
		if err != nil {
			return out
		}
		var ev struct {
			Type    string         `json:"type"`
			Subject string         `json:"subject"`
			Data    map[string]any `json:"data"`
		}
		if json.Unmarshal(m.Value, &ev) == nil {
			out = append(out, mfcFact{Offset: m.Offset, Type: ev.Type[strings.LastIndex(ev.Type, ".")+1:], Subject: ev.Subject, Data: ev.Data})
		}
		if m.Offset >= end-1 {
			break
		}
	}
	return out
}

// readUntilOffset reads topic partition 0 from `from` up to (excluding) `end`.
func (f *wcsFloor) readUntilOffset(topic string, from, end int64) []mfcFact {
	f.t.Helper()
	if end <= from {
		return nil
	}
	return f.readFrom(topic, from, 60*time.Second, func(fs []mfcFact) bool { return len(fs) > 0 && fs[len(fs)-1].Offset >= end-1 })
}

// The same task with MATERIAL_FLOW_CONTROL_MODE=off engages no transport: it stays Pending, no command row is
// written, no consumer is built, and the real material-flow-control never hears of it.
func TestWCSTransport_ModeOffEngagesNothing(t *testing.T) {
	f := startWCSFloor(t)
	ctx := context.Background()
	dsn := f.newDB("feoff", false)
	storage, err := openStorage(ctx, quietLogger(), dsn, dsn, "../../migrations")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(storage.pool.Close)
	publisher, _, closePub, err := buildEventPublisher(storage, f.brokers, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closePub)
	cfg, err := parseTransportBootConfig(func(k string) string {
		if k == "MATERIAL_FLOW_CONTROL_BASE_URL" {
			return f.mfc // set, and still never dialled in mode off
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	w, err := buildTransport(transportDeps{cfg: cfg, storage: storage, publisher: publisher, clock: system.Clock{}, brokers: f.brokers, logger: quietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if w.enabled() || w.consumer != nil || w.request != nil {
		t.Fatalf("mode off must build nothing: %+v", w)
	}
	r := &wcsRun{t: t, f: f, ctx: ctx, storage: storage, create: newCreateTask(storage, publisher, w.request)}
	mark := f.endOffset(mfcTopic)
	tk := r.replenish("TOTE-OFF", "ST1")
	time.Sleep(2 * time.Second)
	r.assertOffEngagesNothing(tk, mark)
}

// assertOffEngagesNothing: the task is Pending with no transport, no command row exists, the real MFC never
// heard of the would-be request id and its topic did not move.
func (r *wcsRun) assertOffEngagesNothing(tk *task.Task, mark int64) {
	t, f, ctx, storage := r.t, r.f, r.ctx, r.storage
	got, _ := storage.taskRepo.FindById(ctx, tk.Id())
	if got.Status() != task.Pending || got.Transport().State != task.TransportNone || got.Transport().Attempt != 0 {
		t.Fatalf("mode off: status %s transport %+v, want Pending and no transport", got.Status(), got.Transport())
	}
	var rowsN int
	if err := storage.pool.QueryRow(ctx, `SELECT count(*) FROM transport_commands`).Scan(&rowsN); err != nil || rowsN != 0 {
		t.Fatalf("mode off wrote %d transport_commands rows (err %v)", rowsN, err)
	}
	if code, _ := f.call(http.MethodGet, f.mfc+"/transport-requests/"+tk.RequestIDFor(1), nil, ""); code != http.StatusNotFound {
		t.Fatalf("real MFC knows %s (GET = %d): mode off must never call it", tk.RequestIDFor(1), code)
	}
	if end := f.endOffset(mfcTopic); end != mark {
		t.Fatalf("the MFC topic moved from %d to %d during the off-mode row", mark, end)
	}
}
