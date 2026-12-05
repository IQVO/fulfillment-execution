//go:build integration

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	inboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

// Rows that go through the REAL wire of the service under test (no use-case seam): a WorkReleased message
// carrying pick.container_id (W0.3a) and a poison record on the material-flow-control topic (P5b-R9).

// wcsRow_wire_pick: wes-work-planning's WorkReleased with pick.container_id from an AutomatedStorage slot goes
// through the real WorkReleased consumer; the pick station comes from MATERIAL_FLOW_CONTROL_PICK_STATION.
func (r *wcsRun) wcsRow_wire_pick(t *testing.T) {
	r.bind(t)
	f := r.f
	const wu = "order-wire-1-line-1"
	mark := f.endOffset(mfcTopic)
	released := kafkago.Message{Key: []byte(wu), Value: cloudEventBytes(t, "ce-wcs-wire-1", "/warehouse/wes-work-planning",
		inboundkafka.TypeWorkReleased, wu, "urn:warehouse:wes-work-planning:events:WorkReleased:v1", map[string]any{
			"path_id": "PICK", "work_unit_id": wu, "ref": "order-wire-1", "line_no": 1, "cpt": time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
			"pick": map[string]any{"sku": "SKU-1", "quantity": 1, "unit": "EACH", "site_id": "WH1", "from_bin": asrsBin, "container_id": "TOTE-W1", "unknown_future_member": true}})}
	var tk *task.Task
	publishUntil(t, r.ctx, producer(t, r.e2e, workReleasedTopic), released, "the wire PICK task to exist", func() bool {
		list, err := r.storage.taskRepo.FindByOrderRef(r.ctx, wu)
		if err != nil || len(list) != 1 {
			return false
		}
		tk = list[0]
		return true
	})
	r.issued = append(r.issued, tk)
	id := tk.RequestIDFor(1)
	r.wait(tk, "the container to arrive and the wire PICK to become available", 120*time.Second, func(x *task.Task) bool {
		return x.Status() == task.Pending && x.Transport().State == task.TransportCompleted
	})
	facts := f.until(mfcTopic, mark, 30*time.Second, "arrival at ST1 of "+id, func(fs []mfcFact) bool {
		return len(named(fs, id, "ContainerArrivedAtStation")) == 1 && len(named(fs, id, "TransportCompleted")) == 1
	})
	if st := named(facts, id, "ContainerArrivedAtStation")[0].Data["station_id"]; st != "ST1" {
		t.Fatalf("arrival station = %v, want ST1 (the configured pick station)", st)
	}
	if got := r.wait(tk, "the transport state", time.Second, inState(task.TransportCompleted)); got.Transport().ContainerID != "TOTE-W1" {
		t.Fatalf("task container = %q, want TOTE-W1 (from the wire)", got.Transport().ContainerID)
	}
}

// wcsRow_dlq: a record that is not a CloudEvent on the MFC topic is dead-lettered to <topic>.dlq: the topic did
// not exist (nothing creates it at boot) and the first write must neither be dropped nor fail on Unknown Topic.
func (r *wcsRun) wcsRow_dlq(t *testing.T) {
	r.bind(t)
	key := fmt.Sprintf("poison-%d", time.Now().UnixNano())
	if err := producer(t, r.e2e, mfcTopic).WriteMessages(r.ctx, kafkago.Message{Key: []byte(key), Value: []byte("this is not a CloudEvent")}); err != nil {
		t.Fatalf("publish the poison record: %v", err)
	}
	m := r.f.awaitRecord(inboundkafka.DeadLetterTopic(mfcTopic), key, 60*time.Second)
	if string(m.Value) != "this is not a CloudEvent" {
		t.Fatalf("dead-lettered value = %q", m.Value)
	}
	hdr := map[string]string{}
	for _, h := range m.Headers {
		hdr[h.Key] = string(h.Value)
	}
	if hdr["x-dlq-original-topic"] != mfcTopic || hdr["x-dlq-error"] == "" {
		t.Fatalf("dead-letter headers = %v, want the original topic and an error", hdr)
	}
}

// awaitRecord reads topic partition 0 from the start until a record with key arrives (the DLQ topic is created
// by the first write, so its first offset is the start of this run's poison).
func (f *wcsFloor) awaitRecord(topic, key string, timeout time.Duration) kafkago.Message {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	rd := kafkago.NewReader(kafkago.ReaderConfig{Brokers: f.brokers, Topic: topic, Partition: 0, MinBytes: 1, MaxBytes: 1 << 20, MaxWait: 500 * time.Millisecond})
	defer func() { _ = rd.Close() }()
	for {
		m, err := rd.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				f.t.Fatalf("no record with key %q reached %s within %s: the poison record was dropped", key, topic, timeout)
			}
			time.Sleep(300 * time.Millisecond)
			continue
		}
		if string(m.Key) == key {
			return m
		}
	}
}
