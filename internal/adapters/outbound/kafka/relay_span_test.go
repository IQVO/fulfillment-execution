package kafka_test

import (
	"context"
	"errors"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	outboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/outbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/observability"
)

// recordRelaySpans installs an in-memory recorder and the W3C propagator, and
// leaves no-op globals behind.
func recordRelaySpans(t *testing.T) *tracetest.SpanRecorder {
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

type relayWriter struct {
	msgs []kafkago.Message
	err  error
}

func (w *relayWriter) WriteMessages(_ context.Context, msgs ...kafkago.Message) error {
	w.msgs = msgs
	return w.err
}

func TestRelaySink_OneProducerSpanPerMessageOnTheStoredTrace(t *testing.T) {
	rec := recordRelaySpans(t)
	parent := "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	stored := []kafkago.Header{{Key: "traceparent", Value: []byte(parent)}}
	w := &relayWriter{}
	msg := outboundkafka.Encoded{Topic: "t", Headers: stored}

	if err := outboundkafka.NewRelaySinkWithWriter(w).Send(context.Background(), msg, msg); err != nil {
		t.Fatalf("send: %v", err)
	}
	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(spans))
	}
	for i, s := range spans {
		sent := trace.SpanContextFromContext(observability.ExtractKafkaTrace(context.Background(), w.msgs[i].Headers))
		if s.SpanKind() != trace.SpanKindProducer || s.Parent().SpanID().String() != "b7ad6b7169203331" ||
			sent.SpanID() != s.SpanContext().SpanID() {
			t.Fatalf("span %d = %v, sent context %v", i, s, sent)
		}
	}
	if string(stored[0].Value) != parent {
		t.Fatal("the stored headers must not be mutated")
	}

	w.err = errors.New("broker down")
	if err := outboundkafka.NewRelaySinkWithWriter(w).Send(context.Background(), msg); err == nil {
		t.Fatal("want the broker error")
	}
	if got := rec.Ended()[2].Status().Code; got != codes.Error {
		t.Fatalf("status = %v, want Error", got)
	}
}
