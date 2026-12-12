package kafka_test

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/events"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

const asrsSlot = "WH1-AUTO-ASRS-A1-03-07-02"

// transportConsumer is the production shape of the WorkReleased consumer with
// the material-flow-control edge in the given mode and a configured pick
// station (plan 05b, W0.3a).
func transportConsumer(t *testing.T, mode usecases.TransportMode, station string) (*kafka.Consumer, *memory.TaskRepo, *memory.TransportCommands) {
	t.Helper()
	tasks, commands := memory.NewTaskRepo(), memory.NewTransportCommands()
	cfg := usecases.TransportConfig{Mode: mode, Retry: usecases.DefaultTransportRetryConfig()}
	apply := &usecases.ApplyWorkReleased{
		CreateTask: &usecases.CreateTask{Tasks: tasks, Publisher: events.NewBufferedPublisher(), Clock: memory.NewFixedClock(epoch), NewId: idSeq("t"),
			Transport: &usecases.RequestTransport{Commands: commands, Config: cfg}},
		Processed:   memory.NewProcessedEventsRepo(),
		Catalogue:   testCatalogue(),
		PickStation: station,
	}
	return &kafka.Consumer{Apply: apply, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, tasks, commands
}

func releasePick(t *testing.T, c *kafka.Consumer, id string, pick map[string]any) {
	t.Helper()
	if err := c.HandleMessage(context.Background(), workReleasedJSONWithPick(id, "ORD-7-line-1", pick)); err != nil {
		t.Fatalf("HandleMessage: %v", err)
	}
}

func onlyPick(t *testing.T, tasks *memory.TaskRepo, status task.Status) *task.Task {
	t.Helper()
	all, err := tasks.FindByOrderRef(context.Background(), "ORD-7-line-1")
	if err != nil || len(all) != 1 || all[0].Status() != status {
		t.Fatalf("want exactly one task in status %s, got %d (err %v)", status, len(all), err)
	}
	return all[0]
}

// pick.container_id from an AutomatedStorage slot requests a PICK transport
// of that container, from the slot's AS/RS logical location to the station.
func TestHandleMessage_PickContainerIdEngagesTheTransport(t *testing.T) {
	c, tasks, commands := transportConsumer(t, usecases.TransportModeHTTP, "PK1")
	releasePick(t, c, "evt-c1", map[string]any{"sku": "SKU-1", "quantity": 1, "unit": "EACH", "site_id": "WH1", "from_bin": asrsSlot, "container_id": "TOTE-0001", "future_field": 1})
	tk := onlyPick(t, tasks, task.AwaitingContainer)
	cmds := commands.All()
	if len(cmds) != 1 {
		t.Fatalf("want 1 transport command, got %d", len(cmds))
	}
	p := cmds[0].Payload
	if p.ContainerID != "TOTE-0001" || p.Purpose != "PICK" || p.Source != "WH1-AUTO-ASRS-A1-00-00-S" || p.Destination != "PK1" || cmds[0].TaskID != string(tk.Id()) {
		t.Fatalf("transport request = %+v (task %s)", p, cmds[0].TaskID)
	}
}

// Every other shape behaves exactly as today: no container id (old producers,
// multi-tote lines), a container id off the AS/RS, no configured station, an
// unusable container id, and the whole edge off.
func TestHandleMessage_PickWithoutAnEngagementStaysPending(t *testing.T) {
	pick := func(extra map[string]any) map[string]any {
		m := map[string]any{"sku": "SKU-1", "quantity": 1, "unit": "EACH", "site_id": "WH1", "from_bin": asrsSlot}
		for k, v := range extra {
			m[k] = v
		}
		return m
	}
	for _, tc := range []struct {
		name    string
		mode    usecases.TransportMode
		station string
		pick    map[string]any
	}{
		{"no container id", usecases.TransportModeHTTP, "PK1", pick(nil)},
		{"container id off the AS/RS", usecases.TransportModeHTTP, "PK1", pick(map[string]any{"container_id": "TOTE-1", "from_bin": "A-01-01"})},
		{"no pick station configured", usecases.TransportModeHTTP, "", pick(map[string]any{"container_id": "TOTE-1"})},
		{"container id the MFC could not accept", usecases.TransportModeHTTP, "PK1", pick(map[string]any{"container_id": "bad id!"})},
		{"mode off engages nothing", usecases.TransportModeOff, "PK1", pick(map[string]any{"container_id": "TOTE-1"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, tasks, commands := transportConsumer(t, tc.mode, tc.station)
			releasePick(t, c, "evt-x", tc.pick)
			onlyPick(t, tasks, task.Pending)
			if n := len(commands.All()); n != 0 {
				t.Fatalf("%d transport commands, want 0", n)
			}
		})
	}
}
