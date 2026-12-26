package kafkacatalog

import (
	"context"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// recordSpans installs an in-memory recorder and the W3C propagator, and
// leaves no-op globals behind.
func recordSpans(t *testing.T) *tracetest.SpanRecorder {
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

func TestConsume_SpanOnTheProducerTraceWithoutPayload(t *testing.T) {
	rec := recordSpans(t)
	c := &Consumer{}
	msg := kafkago.Message{
		Topic:   "warehouse.process-path.events",
		Headers: []kafkago.Header{{Key: "traceparent", Value: []byte("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")}},
		Value: []byte(`{"specversion":"1.0","id":"1","source":"/s","type":"` + TypeProcessPathCreated +
			`","datacontenttype":"application/json","data":["jane@example.com"]}`),
	}
	ctx, err := c.consume(context.Background(), msg)
	if err == nil || strings.Contains(err.Error(), "jane") {
		t.Fatalf("err = %v, want a non-quoting decode error", err)
	}
	spans := rec.Ended()
	if len(spans) != 1 || spans[0].SpanKind() != trace.SpanKindConsumer || spans[0].Status().Code != codes.Error {
		t.Fatalf("spans = %v", spans)
	}
	if spans[0].SpanContext().TraceID().String() != "0af7651916cd43dd8448eb211c80319c" ||
		trace.SpanContextFromContext(ctx).SpanID() != spans[0].SpanContext().SpanID() {
		t.Fatal("span must continue the producer trace and be returned in ctx")
	}
}
