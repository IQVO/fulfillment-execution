package main_test

// Plan WCS-05b task 8: MFC facts through the real consumer, and the
// assertions on the command outbox, the port's wire log and the published
// TaskTransportExhausted.

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/cucumber/godog"
	kafkago "github.com/segmentio/kafka-go"

	kafkain "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
)

// recordingSink is the DLQ double: every dead-lettered message is kept.
type recordingSink struct {
	mu   sync.Mutex
	msgs []kafkago.Message
}

func (s *recordingSink) WriteMessages(_ context.Context, msgs ...kafkago.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.msgs = append(s.msgs, msgs...)
	return nil
}

func (s *recordingSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.msgs)
}

// oneShotReader serves one message, then blocks until ctx ends; committed
// closes when the consumer commits it (the handler returned nil).
type oneShotReader struct {
	msg       kafkago.Message
	served    bool
	committed chan struct{}
}

func (r *oneShotReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	if !r.served {
		r.served = true
		return r.msg, nil
	}
	<-ctx.Done()
	return kafkago.Message{}, ctx.Err()
}

func (r *oneShotReader) CommitMessages(_ context.Context, _ ...kafkago.Message) error {
	close(r.committed)
	return nil
}

var mfcTypes = map[string]string{
	"TransportAccepted":         kafkain.TypeTransportAccepted,
	"TransportRejected":         kafkain.TypeTransportRejected,
	"ContainerArrivedAtStation": kafkain.TypeContainerArrived,
	"TransportCompleted":        kafkain.TypeTransportCompleted,
	"TransportFailed":           kafkain.TypeTransportFailed,
}

// factData is the payload each MFC fact carries (the five pinned schemas).
func factData(kind, requestID, reason, station, at string) map[string]any {
	d := map[string]any{"transport_request_id": requestID, "container_id": "TOTE-1"}
	switch kind {
	case "TransportAccepted":
		d["transport_order_id"], d["accepted_at"] = "to-1", at
	case "TransportRejected":
		d["reason"], d["rejected_at"] = reason, at
	case "ContainerArrivedAtStation":
		d["transport_order_id"], d["station_id"], d["queue_position"], d["arrived_at"] = "to-1", station, 1, at
	case "TransportCompleted":
		d["transport_order_id"], d["completed_at"] = "to-1", at
	case "TransportFailed":
		d["transport_order_id"], d["reason"], d["failed_at"] = "to-1", reason, at
	}
	return d
}

// deliver pushes one fact through the real consumer loop (fetch, handle,
// commit) and waits for the commit; a dead-letter would show on ts.dlq.
func (w *world) deliver(kind, requestID, reason, station string) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	ts.factSeq++
	at := w.clock.Now().UTC().Format(time.RFC3339)
	raw, err := json.Marshal(map[string]any{
		"specversion": "1.0", "id": fmt.Sprintf("mfc-evt-%d", ts.factSeq), "source": "/warehouse/material-flow-control",
		"type": mfcTypes[kind], "subject": "to-1", "time": at, "datacontenttype": "application/json",
		"data": factData(kind, ts.subst(requestID), reason, station, at),
	})
	if err != nil {
		return err
	}
	ts.logs.Reset()
	reader := &oneShotReader{msg: kafkago.Message{Topic: kafkain.MaterialFlowControlTopic, Key: []byte("to-1"), Value: raw}, committed: make(chan struct{})}
	consumer := kafkain.NewMaterialFlowConsumerFromReader(reader, kafkain.MaterialFlowControlTopic, ts.apply, ts.dlq, ts.logger)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	select {
	case <-reader.committed:
	case <-time.After(5 * time.Second):
		cancel()
		<-done
		return fmt.Errorf("the consumer did not commit the %s fact", kind)
	}
	cancel()
	return <-done
}

func (w *world) factArrived(requestID, station string) error {
	return w.deliver("ContainerArrivedAtStation", requestID, "", station)
}

func (w *world) factCompleted(requestID string) error {
	return w.deliver("TransportCompleted", requestID, "", "")
}

func (w *world) factFailed(requestID, reason string) error {
	return w.deliver("TransportFailed", requestID, reason, "")
}

func (w *world) factRejected(requestID, reason string) error {
	return w.deliver("TransportRejected", requestID, reason, "")
}

func (w *world) lastFactSkippedAs(reason string) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	out := ts.logs.String()
	if !strings.Contains(out, "transport fact skipped") || !strings.Contains(out, "reason="+reason) {
		return fmt.Errorf("expected the last fact to be skipped as %q, log:\n%s", reason, out)
	}
	return nil
}

func (w *world) nothingDeadLettered() error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	if n := ts.dlq.count(); n != 0 {
		return fmt.Errorf("expected nothing dead-lettered, %d message(s) were", n)
	}
	return nil
}

func (w *world) registerTransportFactSteps(sc *godog.ScenarioContext) {
	sc.Step(`^material-flow-control publishes ContainerArrivedAtStation for "([^"]*)" at station "([^"]*)"$`, w.factArrived)
	sc.Step(`^material-flow-control publishes TransportCompleted for "([^"]*)"$`, w.factCompleted)
	sc.Step(`^material-flow-control publishes TransportFailed for "([^"]*)" with reason "([^"]*)"$`, w.factFailed)
	sc.Step(`^material-flow-control publishes TransportRejected for "([^"]*)" with reason "([^"]*)"$`, w.factRejected)
	sc.Step(`^the last transport fact was skipped as "([^"]*)"$`, w.lastFactSkippedAs)
	sc.Step(`^nothing was dead-lettered$`, w.nothingDeadLettered)
}
