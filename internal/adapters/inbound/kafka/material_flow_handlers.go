package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"sort"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/observability"
)

// TransportFactApplier is the use case the consumer dispatches to
// (usecases.ApplyTransportFact, Task 3): the single entry for MFC facts.
// A nil return means the fact is fully handled (applied, a logged skip for
// an id this service never issued, or already applied); an error is
// transient.
type TransportFactApplier interface {
	Execute(ctx context.Context, f usecases.TransportFact) error
}

// MaterialFlowConsumedTypes returns the full CloudEvents types this
// consumer declares — the contract test iterates THESE, never a count of
// the producer's catalogue.
//
// It is derived from consumedFacts, the map production dispatches on, so the
// two cannot drift; the result is sorted.
func MaterialFlowConsumedTypes() []string {
	types := make([]string, 0, len(consumedFacts))
	for typ := range consumedFacts {
		types = append(types, typ)
	}
	sort.Strings(types)
	return types
}

// Handle processes one message in a "kafka.consume <topic>" span (parent =
// the producer's span from the headers) with exactly ONE attempt. It returns
// nil when the message is done with (applied, a logged skip by the use case,
// or an undeclared type skipped here) and an error otherwise: a poison one
// (wrapping cloudevents.ErrNotCloudEvent or ErrInvalidMaterialFlowFact,
// never retried) or a transient apply failure (retried by the caller).
func (c *MaterialFlowConsumer) Handle(ctx context.Context, msg kafkago.Message) error {
	ctx = observability.ExtractKafkaTrace(ctx, msg.Headers)
	ctx, span := otel.Tracer(observability.InstrumentationName).Start(ctx,
		"kafka.consume "+msg.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(msg.Topic),
			semconv.MessagingOperationName("process"),
		),
	)
	defer span.End()

	fact, ok, err := decodeMaterialFlowFact(msg.Value)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}
	if !ok {
		c.logSkippedType(ctx, msg)
		return nil
	}
	if err := c.apply.Execute(ctx, fact); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return fmt.Errorf("kafka: apply %s %s: %w", fact.Kind, sanitizeLog(fact.EventID), err)
	}
	return nil
}

// logSkippedType logs an undeclared (but valid) CloudEvent: ContainerSent-
// ToClarification, SubsystemCapacityChanged, the arearestriction types a
// sibling plan adds, anything later. Event-derived values are sanitised.
func (c *MaterialFlowConsumer) logSkippedType(ctx context.Context, msg kafkago.Message) {
	e, err := cloudevents.Decode(msg.Value)
	if err != nil {
		return
	}
	c.logger.Log(ctx, slog.LevelInfo, "skipping material-flow-control event of a type this consumer does not act on",
		"id", sanitizeLog(e.ID()), "type", sanitizeLog(e.Type()), "subject", sanitizeLog(e.Subject()),
		"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset)
}
