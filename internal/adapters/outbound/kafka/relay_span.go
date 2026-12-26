package kafka

import (
	"context"
	"slices"
	"strings"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/fulfillment-execution/internal/observability"
)

// startPublishSpans opens one PRODUCER span per relayed message, parented to
// the trace stored in its headers at outbox write time, and replaces the
// traceparent so the consumer hangs off the publish. The headers are copied:
// the caller's slice stays as stored.
func startPublishSpans(ctx context.Context, msgs []kafkago.Message) []trace.Span {
	spans := make([]trace.Span, len(msgs))
	for i := range msgs {
		spanCtx, span := otel.Tracer(observability.InstrumentationName).Start(
			observability.ExtractKafkaTrace(ctx, msgs[i].Headers),
			"kafka.publish "+msgs[i].Topic,
			trace.WithSpanKind(trace.SpanKindProducer),
			trace.WithAttributes(
				semconv.MessagingSystemKafka,
				semconv.MessagingDestinationName(msgs[i].Topic),
				semconv.MessagingOperationName("publish"),
			),
		)
		spans[i] = span
		// A row stored without trace context relays exactly as stored.
		if hasTraceparent(msgs[i].Headers) {
			headers := slices.Clone(msgs[i].Headers)
			observability.InjectKafkaTrace(spanCtx, &headers)
			msgs[i].Headers = headers
		}
	}
	return spans
}

func hasTraceparent(headers []kafkago.Header) bool {
	return slices.ContainsFunc(headers, func(h kafkago.Header) bool { return strings.EqualFold(h.Key, "traceparent") })
}

func endPublishSpans(spans []trace.Span, err error) {
	for _, span := range spans {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "publish failed")
		}
		span.End()
	}
}
