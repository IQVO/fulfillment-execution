package main_test

// Plan WCS-05b task 8: assertions on the command outbox, the port's wire log
// and the published TaskTransportExhausted (as its outbox row).

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/cucumber/godog"

	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

// --- the command outbox and the wire ---------------------------------------

func (w *world) commandCountIs(n int) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	if got := len(ts.commands.All()); got != n {
		return fmt.Errorf("expected %d transport command(s) queued, got %d: %+v", n, got, ts.commands.All())
	}
	return nil
}

func (ts *transportState) command(id string) (ports.TransportCommand, error) {
	id = ts.subst(id)
	for _, c := range ts.commands.All() {
		if c.ID == id {
			return c, nil
		}
	}
	return ports.TransportCommand{}, fmt.Errorf("no transport command %q queued: %+v", id, ts.commands.All())
}

func (w *world) commandIs(id, kind, purpose, from, to, container string) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	c, err := ts.command(id)
	if err != nil {
		return err
	}
	p := c.Payload
	if string(c.Kind) != kind || p.Purpose != purpose || p.Source != from || p.Destination != to || p.ContainerID != container || p.RequestID != c.ID {
		return fmt.Errorf("command %s is %s %+v, want %s %s %s -> %s for %s", c.ID, c.Kind, p, kind, purpose, from, to, container)
	}
	return nil
}

func (w *world) commandKeyIs(id, key string) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	c, err := ts.command(id)
	if err != nil {
		return err
	}
	if want := ts.subst(key); c.IdempotencyKey != want || c.Payload.IdempotencyKey != want {
		return fmt.Errorf("command %s carries key %q/%q, want %q", c.ID, c.IdempotencyKey, c.Payload.IdempotencyKey, want)
	}
	return nil
}

func (w *world) commandStatusIs(id, status string) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	if got := ts.commands.StatusOf(ts.subst(id)); got != status {
		return fmt.Errorf("command %s is %q, want %q", id, got, status)
	}
	return nil
}

func (w *world) commandDueAfterStart(id string, seconds int) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	c, err := ts.command(id)
	if err != nil {
		return err
	}
	if want := scenarioStart.Add(time.Duration(seconds) * time.Second); !c.NextAttemptAt.Equal(want) {
		return fmt.Errorf("command %s is due at %v, want %v", c.ID, c.NextAttemptAt, want)
	}
	return nil
}

func (w *world) commandsDueAtOffsets(list string) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	var got []time.Duration
	rows := ts.commands.All()
	sort.Slice(rows, func(i, j int) bool { return rows[i].CreatedAt.Before(rows[j].CreatedAt) })
	for _, c := range rows {
		got = append(got, c.CreatedAt.Sub(scenarioStart))
	}
	var want []time.Duration
	for _, s := range splitList(list) {
		d, err := time.ParseDuration(s)
		if err != nil {
			return err
		}
		want = append(want, d)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		return fmt.Errorf("transport commands are due at %v, want %v", got, want)
	}
	return nil
}

func (w *world) wireRequestsAre(list string) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	var got []string
	for _, r := range ts.mfc.Requests() {
		got = append(got, r.RequestID)
	}
	want := splitList(ts.subst(list))
	if strings.Join(got, ",") != strings.Join(want, ",") {
		return fmt.Errorf("wire requests were %v, want %v", got, want)
	}
	return nil
}

func (w *world) wireKeysAreDistinct() error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, r := range ts.mfc.Requests() {
		if seen[r.IdempotencyKey] || r.IdempotencyKey != r.RequestID {
			return fmt.Errorf("idempotency key %q of request %q is reused or is not the attempt's own", r.IdempotencyKey, r.RequestID)
		}
		seen[r.IdempotencyKey] = true
	}
	return nil
}

// --- the escalation event, as the outbox row carries it ---------------------

func (w *world) exhaustedRowIs(key, eventType string, table *godog.Table) error {
	ts, err := w.transportReady()
	if err != nil {
		return err
	}
	var ev *shared.TaskTransportExhausted
	for _, e := range w.publisher.Events() {
		if x, ok := e.(shared.TaskTransportExhausted); ok {
			ev = &x
		}
	}
	if ev == nil {
		return errors.New("no TaskTransportExhausted was published")
	}
	p := outboundkafka.NewPublisherWithWriter(nil, nil, nil, func() string { return "bdd-outbox-id" })
	encs, err := p.Encode(context.Background(), *ev)
	if err != nil {
		return fmt.Errorf("encode the event: %w", err)
	}
	if len(encs) != 1 {
		return fmt.Errorf("the event encodes to %d outbox rows, want 1", len(encs))
	}
	if encs[0].EventType != eventType || string(encs[0].Key) != ts.subst(key) || encs[0].Topic != outboundkafka.Topic {
		return fmt.Errorf("outbox row is %s / key %q on %s, want %s / %q on %s", encs[0].EventType, encs[0].Key, encs[0].Topic, eventType, ts.subst(key), outboundkafka.Topic)
	}
	e, err := cloudevents.Decode(encs[0].Value)
	if err != nil {
		return err
	}
	var data map[string]any
	if err := e.DataAs(&data); err != nil {
		return err
	}
	for _, row := range table.Rows {
		field, want := row.Cells[0].Value, ts.subst(row.Cells[1].Value)
		if got := fmt.Sprint(data[field]); got != want {
			return fmt.Errorf("data.%s is %q, want %q (data: %v)", field, got, want, data)
		}
	}
	return nil
}

func (w *world) nTransportCommandsQueued(n int) error { return w.commandCountIs(n) }

func (w *world) registerTransportAssertSteps(sc *godog.ScenarioContext) {
	sc.Step(`^exactly (\d+) transport commands? (?:is|are) queued$`, w.nTransportCommandsQueued)
	sc.Step(`^the transport command "([^"]*)" is a "([^"]*)" for purpose "([^"]*)" from "([^"]*)" to "([^"]*)" for container "([^"]*)"$`, w.commandIs)
	sc.Step(`^the transport command "([^"]*)" carries the idempotency key "([^"]*)"$`, w.commandKeyIs)
	sc.Step(`^the transport command "([^"]*)" is "([^"]*)"$`, w.commandStatusIs)
	sc.Step(`^the transport command "([^"]*)" is due (\d+) seconds after the start$`, w.commandDueAfterStart)
	sc.Step(`^the transport commands are due at offsets "([^"]*)" from the start$`, w.commandsDueAtOffsets)
	sc.Step(`^the wire requests, in order, are "([^"]*)"$`, w.wireRequestsAre)
	sc.Step(`^the wire idempotency keys are all distinct$`, w.wireKeysAreDistinct)
	sc.Step(`^the published TaskTransportExhausted is keyed by "([^"]*)" with type "([^"]*)" and data:$`, w.exhaustedRowIs)
}
