package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v4"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// DefaultMaterialFlowConsumerGroup is the consumer group used when
// MATERIAL_FLOW_CONTROL_CONSUMER_GROUP is unset (plan 05b).
const DefaultMaterialFlowConsumerGroup = "fulfillment-execution.material-flow-control-events"

// MaterialFlowConsumerGroup resolves the consumer group from the value of
// MATERIAL_FLOW_CONTROL_CONSUMER_GROUP: blank means the default.
func MaterialFlowConsumerGroup(fromEnv string) string {
	if g := strings.TrimSpace(fromEnv); g != "" {
		return g
	}
	return DefaultMaterialFlowConsumerGroup
}

// MaterialFlowConsumer applies material-flow-control's transport facts
// (TransportAccepted, TransportRejected, ContainerArrivedAtStation,
// TransportCompleted, TransportFailed) to the tasks that requested them.
//
// Delivery contract (fleet consumer checklist): FetchMessage, then the
// use case claims the CloudEvents id and mutates the task in ONE unit of
// work, then CommitMessages — only after the handler returned nil. A
// transient failure retries the same message in-process (maxHandlerAttempts,
// the repo's bounded backoff) and is then dead-lettered to <topic>.dlq with
// the repo's x-dlq-* headers; a poison message (not a CloudEvent, a declared
// type with a payload that breaks the contract) is dead-lettered at once and
// never retried. An undeclared type is committed past with a log line.
type MaterialFlowConsumer struct {
	reader fetchCommitReader
	closer interface{ Close() error }
	topic  string
	apply  TransportFactApplier
	dlq    DeadLetterSink
	logger *slog.Logger

	retryInitial time.Duration
	retryMax     time.Duration
}

// NewMaterialFlowConsumer builds the consumer over a kafka-go reader in
// consumer group groupID (never a literal). The mode gate lives HERE: only
// MATERIAL_FLOW_CONTROL_MODE=http builds a reader; off returns (nil, nil) —
// no reader, no goroutine for the caller to start; any other mode (there is
// no permissive on a request edge, D2) is an error. A brand-new group starts
// at the FIRST offset: replaying history is harmless (a fact for an id this
// service never issued is a logged skip) while skipping to the latest could
// lose a fact published between a request and the group's first join.
func NewMaterialFlowConsumer(mode usecases.TransportMode, brokers []string, topic, groupID string, apply TransportFactApplier, dlq DeadLetterSink, logger *slog.Logger) (*MaterialFlowConsumer, error) {
	switch mode {
	case usecases.TransportModeOff, "":
		return nil, nil
	case usecases.TransportModeHTTP:
	default:
		return nil, fmt.Errorf("%w: %q", usecases.ErrInvalidTransportMode, mode)
	}
	if strings.TrimSpace(groupID) == "" {
		return nil, errors.New("kafka: material-flow-control consumer needs a consumer group (MATERIAL_FLOW_CONTROL_CONSUMER_GROUP)")
	}
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:     brokers,
		Topic:       topic,
		GroupID:     groupID,
		StartOffset: kafkago.FirstOffset,
		MaxWait:     readerMaxWait,
	})
	c := NewMaterialFlowConsumerFromReader(reader, topic, apply, dlq, logger)
	c.closer = reader
	return c, nil
}

// NewMaterialFlowConsumerFromReader builds the consumer over any
// fetchCommitReader (tests pass a fake). dlq may be nil (no dead-lettering).
func NewMaterialFlowConsumerFromReader(reader fetchCommitReader, topic string, apply TransportFactApplier, dlq DeadLetterSink, logger *slog.Logger) *MaterialFlowConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &MaterialFlowConsumer{
		reader: reader, topic: topic, apply: apply, dlq: dlq, logger: logger,
		retryInitial: retryInitialInterval, retryMax: retryMaxInterval,
	}
}

// WithRetryIntervals overrides the in-process retry backoff bounds (tests).
func (c *MaterialFlowConsumer) WithRetryIntervals(initial, maxInterval time.Duration) *MaterialFlowConsumer {
	c.retryInitial, c.retryMax = initial, maxInterval
	return c
}

// Close releases the underlying Kafka reader (a no-op for an injected one).
func (c *MaterialFlowConsumer) Close() error {
	if c.closer == nil {
		return nil
	}
	return c.closer.Close()
}

// Run fetches, settles and commits until ctx is cancelled. Broker read
// errors are retried with backoff (never giving up). A message whose
// handling is interrupted by ctx is neither dead-lettered nor committed: it
// is redelivered, and the use case's inbox claim makes the replay safe.
func (c *MaterialFlowConsumer) Run(ctx context.Context) error {
	readPolicy := newRecoverBackoff()
	for {
		msg, ok := fetchRecovering(ctx, c.reader, readPolicy, c.logger, c.topic)
		if !ok {
			return nil
		}
		if !c.settle(ctx, msg) {
			return nil
		}
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			c.logger.WarnContext(ctx, "kafka commit failed; the message will be redelivered and deduplicated",
				"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "error", sanitizeErr(err))
		}
	}
}

// settle handles msg until it is done with. It reports false — nothing
// dead-lettered, nothing to commit — only when ctx ended first.
func (c *MaterialFlowConsumer) settle(ctx context.Context, msg kafkago.Message) bool {
	policy := backoff.WithContext(backoff.WithMaxRetries(backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(c.retryInitial),
		backoff.WithMaxInterval(c.retryMax),
	), maxHandlerAttempts-1), ctx)
	var err error
	for {
		if err = c.Handle(ctx, msg); err == nil {
			return true
		}
		ctx := spanContextOf(ctx, err)
		if isPoison(err) {
			break
		}
		wait := policy.NextBackOff()
		if wait == backoff.Stop || ctx.Err() != nil {
			break
		}
		c.logger.WarnContext(ctx, "applying a material-flow-control fact failed; retrying the same message",
			"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "retry_in", wait.String(), "error", sanitizeErr(err))
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
	if ctx.Err() != nil {
		return false
	}
	c.deadLetter(spanContextOf(ctx, err), msg, err)
	return true
}

// isPoison reports a deterministic failure no retry can fix.
func isPoison(err error) bool {
	return errors.Is(err, cloudevents.ErrNotCloudEvent) || errors.Is(err, ErrInvalidMaterialFlowFact)
}

// deadLetter publishes msg to <topic>.dlq through the repo's one DLQ writer
// (Consumer.SendToDeadLetter: key/value/headers preserved, x-dlq-* added).
func (c *MaterialFlowConsumer) deadLetter(ctx context.Context, msg kafkago.Message, cause error) {
	attrs := []any{"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "error", sanitizeErr(cause)}
	if isPoison(cause) {
		c.logger.WarnContext(ctx, "kafka message is poison (not a CloudEvent or a broken payload); dead-lettering", attrs...)
	} else {
		c.logger.ErrorContext(ctx, "kafka message handling failed after retries; dead-lettering", attrs...)
	}
	(&Consumer{DeadLetter: c.dlq, Logger: c.logger}).SendToDeadLetter(ctx, msg, cause)
}
