package kafka_test

import (
	"context"
	"testing"
	"time"

	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// TaskCompleted.data.site_id (ADR 0070): the optional site the completed
// task's work was done at, additive on TaskCompleted v1. Resolved by the
// encoder from what the loaded Task already knows, in a fixed order: the
// order site (ADR 0065), then the placement site (pick plan, or the site
// segment of a RELOCATE/REPLENISH bin), then the transfer block's site. A
// site failing ^[A-Z0-9]+$ is dropped; nothing is ever derived from an id.

// siteBinAt is a well-formed facility-layout LocationCode (seven segments) in
// the given site.
func siteBinAt(site string) string { return site + "-A-01-02-03-04-05" }

func siteClaimedAt() time.Time { return goldenAt.Add(-245 * time.Second) }

func siteClaim(t *testing.T, tk *task.Task, station shared.StationId, caps ...shared.Capability) *task.Task {
	t.Helper()
	if err := tk.Claim(station, shared.NewCapabilitySet(caps...), siteClaimedAt(), 10*time.Minute); err != nil {
		t.Fatalf("claim: %v", err)
	}
	return tk
}

func sitedPickTask(t *testing.T, id shared.TaskId, planSite string) *task.Task {
	t.Helper()
	plan, err := task.NewPickPlan("SKU-1", 2, "EACH", planSite, "BIN-7")
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	tk := task.New(id, task.Pick, shared.NewCPT(goldenAt.Add(time.Hour)), "wu-"+shared.OrderRef(id), shared.NewCapabilitySet("pick"), false, false)
	return siteClaim(t, tk.WithPickPlan(&plan, 0), "station-03", "pick")
}

func publishSiteCompleted(t *testing.T, tk *task.Task, ev shared.TaskCompleted) *fakeWriter {
	t.Helper()
	tasks := memory.NewTaskRepo()
	if err := tasks.Save(context.Background(), tk); err != nil {
		t.Fatalf("save: %v", err)
	}
	w := &fakeWriter{}
	p := outboundkafka.NewPublisherWithWriter(w, tasks, memory.NewStationRepo(), goldenID1)
	if err := p.Publish(context.Background(), ev); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(w.msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(w.msgs))
	}
	return w
}

const goldenEnvelopeHead = `{
		"specversion":"1.0",
		"id":"` + goldenID + `",
		"source":"/warehouse/fulfillment-execution",
		"type":"com.warehouse.wes.fulfillment-execution.task.TaskCompleted",
		"datacontenttype":"application/json",
		"time":"2026-09-30T15:00:00Z",
		"dataschema":"urn:warehouse:fulfillment-execution:events:TaskCompleted:v1",`

// Golden: an order task publishes the order's site next to order_ref/line_no.
func TestGolden_Integration_TaskCompleted_WithSite_OrderTask(t *testing.T) {
	tk := task.New("task-8a1f", task.Pick, shared.NewCPT(goldenAt.Add(time.Hour)), "order-8a1f-line-2", shared.NewCapabilitySet("pick"), false, false).
		WithSourceOrderId("order-8a1f").WithSourceLineNo(2).WithOrderSiteId("WH1")
	siteClaim(t, tk, "station-03", "pick")
	w := publishSiteCompleted(t, tk, shared.NewTaskCompleted("task-8a1f", "station-03", goldenAt))
	assertGolden(t, w.msgs[0], "task-8a1f", goldenEnvelopeHead+`
		"subject":"task-8a1f",
		"data":{"task_id":"task-8a1f","station_id":"station-03","work_unit_id":"order-8a1f-line-2","duration_seconds":245,"task_type":"PICK","order_ref":"order-8a1f","line_no":2,"site_id":"WH1"}
	}`)
}

// Golden: a pick-plan task with no order site publishes the plan's site.
func TestGolden_Integration_TaskCompleted_WithSite_PickPlanTask(t *testing.T) {
	tk := sitedPickTask(t, "task-pp-1", "WH2")
	w := publishSiteCompleted(t, tk, shared.NewTaskCompleted("task-pp-1", "station-03", goldenAt))
	assertGolden(t, w.msgs[0], "task-pp-1", goldenEnvelopeHead+`
		"subject":"task-pp-1",
		"data":{"task_id":"task-pp-1","station_id":"station-03","work_unit_id":"wu-task-pp-1","duration_seconds":245,"task_type":"PICK","site_id":"WH2"}
	}`)
}

// Golden: a RELOCATE task publishes the site segment of its planned bin,
// next to the executed-move fields of ADR 0047.
func TestGolden_Integration_TaskCompleted_WithSite_RelocateTask(t *testing.T) {
	move, err := task.NewRelocationMove("plan-7", 3, "Vacate", "SKU-1", siteBinAt("WH3"), "")
	if err != nil {
		t.Fatalf("move: %v", err)
	}
	tk := siteClaim(t, task.NewRelocationTask("task-rel-1", shared.NewCPT(goldenAt.Add(time.Hour)), "slot-plan-7-move-3", shared.NewCapabilitySet("relocate"), move), "station-07", "relocate")
	ev := shared.NewRelocationTaskCompleted("task-rel-1", "station-07", goldenAt, shared.TaskRelocation{
		SKU: "SKU-1", FromBin: siteBinAt("WH3"), ToBin: siteBinAt("WH3") + "9", Quantity: 12, Ref: "plan-7:3",
	})
	w := publishSiteCompleted(t, tk, ev)
	assertGolden(t, w.msgs[0], "task-rel-1", goldenEnvelopeHead+`
		"subject":"task-rel-1",
		"data":{"task_id":"task-rel-1","station_id":"station-07","work_unit_id":"slot-plan-7-move-3","duration_seconds":245,"task_type":"RELOCATE","site_id":"WH3",
			"sku":"SKU-1","from_bin":"WH3-A-01-02-03-04-05","to_bin":"WH3-A-01-02-03-04-059","quantity":12,"relocation_ref":"plan-7:3"}
	}`)
}

// Golden: a transfer task falls through to the transfer block's site.
func TestGolden_Integration_TaskCompleted_WithSite_TransferTask(t *testing.T) {
	tk := task.NewTransferTask("task-tr-1", task.Dispatch, shared.NewCPT(goldenAt.Add(time.Hour)), "xfer-1", shared.NewCapabilitySet(), false, false,
		task.TransferDetails{TransferRef: "xfer-1", DemandId: "dem-1", WorkKind: task.WorkKindTransferDispatch, SiteId: "WH4", SKU: "SKU-1", Quantity: 3})
	siteClaim(t, tk, "station-03")
	w := publishSiteCompleted(t, tk, shared.NewTaskCompleted("task-tr-1", "station-03", goldenAt))
	_, data := decodeCE[map[string]any](t, w.msgs[0].Value)
	if data["site_id"] != "WH4" {
		t.Errorf("site_id = %v, want WH4 (transfer block site); data=%v", data["site_id"], data)
	}
}

// NoSite: a task that knows no site publishes the legacy payload byte for
// byte (the _NoOrderRef golden, unchanged): site_id is omitted, never "".
func TestGolden_Integration_TaskCompleted_NoSite(t *testing.T) {
	tk := task.New("task-8a1f", task.Pick, shared.NewCPT(goldenAt.Add(time.Hour)), "wu-8a1f", shared.NewCapabilitySet("pick"), false, false)
	siteClaim(t, tk, "station-03", "pick")
	w := publishSiteCompleted(t, tk, shared.NewTaskCompleted("task-8a1f", "station-03", goldenAt))
	assertGolden(t, w.msgs[0], "task-8a1f", goldenEnvelopeHead+`
		"subject":"task-8a1f",
		"data":{"task_id":"task-8a1f","station_id":"station-03","work_unit_id":"wu-8a1f","duration_seconds":245,"task_type":"PICK"}
	}`)
}

// Resolution order: the order site wins over the placement site, the
// placement site over the transfer site; an invalid candidate is dropped
// and the next one is tried; nothing is derived from ids or bin prefixes.
func TestPublish_TaskCompletedSiteResolution(t *testing.T) {
	plan := func(site string) *task.PickPlan {
		p, err := task.NewPickPlan("SKU-1", 1, "EACH", site, "BIN-7")
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		return &p
	}
	transfer := task.TransferDetails{TransferRef: "x", DemandId: "d", WorkKind: task.WorkKindTransferPick, SKU: "SKU-1", Quantity: 1}
	for _, tc := range []struct {
		name string
		make func() *task.Task
		want string
	}{
		{"order site beats placement site", func() *task.Task {
			return sitedPickTask(t, "t1", "PLANSITE").WithOrderSiteId("ORDSITE")
		}, "ORDSITE"},
		{"invalid order site is never held, placement is used", func() *task.Task {
			return sitedPickTask(t, "t1", "PLANSITE").WithOrderSiteId("wh-1")
		}, "PLANSITE"},
		{"lowercase placement site is dropped", func() *task.Task { return sitedPickTask(t, "t1", "wh1") }, ""},
		{"invalid placement site falls through to the transfer site", func() *task.Task {
			tr := transfer
			tr.SiteId = "XFER1"
			tk := task.NewTransferTask("t1", task.Pick, shared.NewCPT(goldenAt.Add(time.Hour)), "wu-t1", shared.NewCapabilitySet(), false, false, tr)
			return siteClaim(t, tk.WithPickPlan(plan("bad site"), 0), "station-03")
		}, "XFER1"},
		{"placement beats transfer", func() *task.Task {
			tr := transfer
			tr.SiteId = "XFER1"
			tk := task.NewTransferTask("t1", task.Pick, shared.NewCPT(goldenAt.Add(time.Hour)), "wu-t1", shared.NewCapabilitySet(), false, false, tr)
			return siteClaim(t, tk.WithPickPlan(plan("PLAN1"), 0), "station-03")
		}, "PLAN1"},
		{"invalid transfer site is dropped", func() *task.Task {
			tr := transfer
			tr.SiteId = "x y"
			return siteClaim(t, task.NewTransferTask("t1", task.Dispatch, shared.NewCPT(goldenAt.Add(time.Hour)), "wu-t1", shared.NewCapabilitySet(), false, false, tr), "station-03")
		}, ""},
		{"never derived from an id", func() *task.Task {
			tk := task.New("t1", task.Pick, shared.NewCPT(goldenAt.Add(time.Hour)), "WH9-order-line-1", shared.NewCapabilitySet(), false, false).WithSourceOrderId("WH9-order")
			return siteClaim(t, tk, "station-03")
		}, ""},
		{"never derived from a bin without a site pick plan", func() *task.Task {
			tk := task.New("t1", task.Pick, shared.NewCPT(goldenAt.Add(time.Hour)), "wu-t1", shared.NewCapabilitySet(), false, false)
			p := plan("")
			return siteClaim(t, tk.WithPickPlan(p, 0), "station-03")
		}, ""},
		{"a bin that is not a location code has no site", func() *task.Task {
			move, err := task.NewRelocationMove("plan-7", 1, "Vacate", "SKU-1", "FWD-A", "")
			if err != nil {
				t.Fatalf("move: %v", err)
			}
			return siteClaim(t, task.NewRelocationTask("t1", shared.NewCPT(goldenAt.Add(time.Hour)), "wu-t1", shared.NewCapabilitySet(), move), "station-03")
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := publishSiteCompleted(t, tc.make(), shared.NewTaskCompleted("t1", "station-03", goldenAt))
			_, data := decodeCE[map[string]any](t, w.msgs[0].Value)
			got, present := data["site_id"]
			if tc.want == "" {
				if present {
					t.Fatalf("site_id must be omitted, got %v", got)
				}
				return
			}
			if got != tc.want {
				t.Errorf("site_id = %v, want %q", got, tc.want)
			}
		})
	}
}

// A completed task that can no longer be found has no site to name: the
// field is omitted, as every other enrichment is.
func TestPublish_TaskCompletedOmitsSiteWhenTaskNotFound(t *testing.T) {
	w := &fakeWriter{}
	p := outboundkafka.NewPublisherWithWriter(w, memory.NewTaskRepo(), memory.NewStationRepo(), goldenID1)
	if err := p.Publish(context.Background(), shared.NewTaskCompleted("ghost", "station-03", goldenAt)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if _, data := decodeCE[map[string]any](t, w.msgs[0].Value); data["site_id"] != nil {
		t.Errorf("site_id must be omitted, got %v", data["site_id"])
	}
}
