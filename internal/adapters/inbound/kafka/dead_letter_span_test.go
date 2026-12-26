package kafka

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/fulfillment-execution/internal/observability"
)

// recordConsumerSpans installs an in-memory recorder and the W3C propagator, and
// leaves no-op globals behind.
func recordConsumerSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})
	return rec
}

type captureSink struct{ msgs []kafkago.Message }

func (s *captureSink) WriteMessages(_ context.Context, msgs ...kafkago.Message) error {
	s.msgs = append(s.msgs, msgs...)
	return nil
}

// A poison WorkReleased: the failure line and the dead letter stay on the
// consume trace, and x-dlq-error keeps the cause without quoted values.
func TestSettle_PoisonMessageKeepsTraceAndHidesPayload(t *testing.T) {
	rec := recordConsumerSpans(t)
	var logs bytes.Buffer
	sink := &captureSink{}
	c := &Consumer{DeadLetter: sink, Logger: slog.New(observability.NewSlogHandler(slog.NewJSONHandler(&logs, nil)))}
	msg := kafkago.Message{Topic: "warehouse.work", Value: []byte(`{"specversion":"1.0","id":"e1","source":"/s","type":"` +
		TypeWorkReleased + `","datacontenttype":"application/json","data":{"transfer_ref":"jane@example.com","work_kind":"nope"}}`)}

	if !c.settle(context.Background(), msg) {
		t.Fatal("settle = false, want the poison message dead-lettered")
	}
	spans := rec.Ended()
	if len(spans) != 2 || spans[0].SpanKind() != trace.SpanKindConsumer || spans[1].SpanKind() != trace.SpanKindProducer {
		t.Fatalf("spans = %v, want consume then publish", spans)
	}
	if spans[1].Parent().SpanID() != spans[0].SpanContext().SpanID() {
		t.Fatal("the dead-letter publish must be a child of the consume span")
	}
	if strings.Contains(spans[0].Status().Description, "jane") || strings.Contains(logs.String(), "jane") {
		t.Fatalf("payload leaked: %q %s", spans[0].Status().Description, logs.String())
	}
	if !strings.Contains(logs.String(), spans[0].SpanContext().TraceID().String()) {
		t.Fatalf("failure line has no trace_id: %s", logs.String())
	}
	headers := sink.msgs[0].Headers
	got := trace.SpanContextFromContext(observability.ExtractKafkaTrace(context.Background(), headers))
	if got.SpanID() != spans[1].SpanContext().SpanID() {
		t.Fatal("the dead letter must carry the publish span's traceparent")
	}
	var cause string
	for _, h := range headers {
		if h.Key == "x-dlq-error" {
			cause = string(h.Value)
		}
	}
	if !strings.Contains(cause, "work_kind") {
		t.Fatalf("x-dlq-error = %q, want the full cause", cause)
	}
}

func TestDescribe_DatabaseErrorDropsTheServerMessage(t *testing.T) {
	err := errors.Join(errors.New("apply"), &pgconn.PgError{Code: "22P02", Message: `invalid input "jane"`})
	if got := describe(err); got != "database error (SQLSTATE 22P02)" {
		t.Fatalf("describe = %q", got)
	}
}
