package kafka

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/cenkalti/backoff/v4"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// Retry bounds for a transient apply failure. The SAME message is retried
// until it succeeds or the consumer is stopped; its offset is never
// committed on failure.
const (
	layoutRetryInitialInterval = 200 * time.Millisecond
	layoutRetryMaxInterval     = 5 * time.Second
)

// FacilityLayoutConsumer keeps the local layout copy (ADR 0073: the access
// profile of each aisle, the handling unit of each slot) current from
// facility-layout's events on warehouse.facility.events. It applies four
// types (decodeFacilityLayout); the rest of that topic's Published Language
// is ignored.
//
// Delivery contract (that of ProductClassifiedConsumer): FetchMessage, then
// the CloudEvents-id claim and the guarded write in ONE transaction
// (usecases.ApplyFacilityLayoutEvent), then CommitMessages. A transient
// failure is retried on the same message with capped backoff; a message that
// is not a valid CloudEvent, or one of the four types with an invalid
// payload, is WARN-logged and committed past; any other type is ignored and
// committed past.
type FacilityLayoutConsumer struct {
	reader fetchCommitReader
	closer interface{ Close() error }
	topic  string
	apply  *usecases.ApplyFacilityLayoutEvent
	logger *slog.Logger

	retryInitial time.Duration
	retryMax     time.Duration
}

// NewFacilityLayoutConsumer builds the consumer over a kafka-go reader in
// consumer group groupID (from FACILITY_LAYOUT_CONSUMER_GROUP; never a
// literal). A brand-new group starts at the EARLIEST offset: the copy must
// see the whole layout history, not only what is published after the first
// deploy.
func NewFacilityLayoutConsumer(brokers []string, topic, groupID string, apply *usecases.ApplyFacilityLayoutEvent, logger *slog.Logger) (*FacilityLayoutConsumer, error) {
	if groupID == "" {
		return nil, errors.New("kafka: facility-layout consumer needs a consumer group (FACILITY_LAYOUT_CONSUMER_GROUP)")
	}
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:     brokers,
		Topic:       topic,
		GroupID:     groupID,
		StartOffset: kafkago.FirstOffset,
		MaxWait:     readerMaxWait,
	})
	c := NewFacilityLayoutConsumerFromReader(reader, topic, apply, logger)
	c.closer = reader
	return c, nil
}

// NewFacilityLayoutConsumerFromReader builds the consumer over any
// fetchCommitReader (unit tests pass a fake).
func NewFacilityLayoutConsumerFromReader(reader fetchCommitReader, topic string, apply *usecases.ApplyFacilityLayoutEvent, logger *slog.Logger) *FacilityLayoutConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &FacilityLayoutConsumer{
		reader:       reader,
		topic:        topic,
		apply:        apply,
		logger:       logger,
		retryInitial: layoutRetryInitialInterval,
		retryMax:     layoutRetryMaxInterval,
	}
}

// WithRetryIntervals overrides the transient-failure backoff bounds (tests).
func (c *FacilityLayoutConsumer) WithRetryIntervals(initial, maxInterval time.Duration) *FacilityLayoutConsumer {
	c.retryInitial, c.retryMax = initial, maxInterval
	return c
}

// Close releases the underlying Kafka reader (a no-op for an injected one).
func (c *FacilityLayoutConsumer) Close() error {
	if c.closer == nil {
		return nil
	}
	return c.closer.Close()
}

// Run fetches, applies and commits until ctx is cancelled. Broker read
// errors are retried with backoff (never giving up). A message whose
// handling is interrupted by ctx is NOT committed: it is redelivered to the
// next owner of the partition.
func (c *FacilityLayoutConsumer) Run(ctx context.Context) error {
	readPolicy := newRecoverBackoff()
	for {
		msg, ok := c.fetchRecovering(ctx, readPolicy)
		if !ok {
			return nil
		}
		if !c.handleUntilDone(ctx, msg) {
			return nil
		}
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			// The effect is committed and deduped on the CloudEvents id,
			// so a redelivery caused by this lost commit is harmless.
			c.logger.WarnContext(ctx, "kafka commit failed; the message will be redelivered and deduplicated",
				"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "error", sanitizeErr(err))
		}
	}
}

// fetchRecovering fetches the next message, riding out broker failures with
// backoff. ok=false only when ctx is done.
func (c *FacilityLayoutConsumer) fetchRecovering(ctx context.Context, policy backoff.BackOff) (kafkago.Message, bool) {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err == nil {
			policy.Reset()
			return msg, true
		}
		if ctx.Err() != nil {
			return kafkago.Message{}, false
		}
		wait := policy.NextBackOff()
		c.logger.WarnContext(ctx, "kafka fetch failed; retrying", "topic", c.topic, "retry_in", wait.String(), "error", sanitizeErr(err))
		select {
		case <-ctx.Done():
			return kafkago.Message{}, false
		case <-time.After(wait):
		}
	}
}

// handleUntilDone retries Handle on the SAME message until it returns nil.
// It returns false only when ctx ended first (the message stays uncommitted).
func (c *FacilityLayoutConsumer) handleUntilDone(ctx context.Context, msg kafkago.Message) bool {
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(c.retryInitial),
		backoff.WithMaxInterval(c.retryMax),
		backoff.WithMaxElapsedTime(0),
	)
	for {
		err := c.Handle(ctx, msg)
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		wait := policy.NextBackOff()
		c.logger.ErrorContext(spanContextOf(ctx, err), "applying a facility-layout event failed; retrying the same message",
			"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "retry_in", wait.String(), "error", sanitizeErr(err))
		select {
		case <-ctx.Done():
			return false
		case <-time.After(wait):
		}
	}
}

// Handle processes one message in a "kafka.consume <topic>" span (parent =
// the producer's span from the headers). It returns nil when the message is
// done with (applied, stale, duplicate, ignored type, or skipped as invalid)
// and an error only for a transient failure worth retrying.
func (c *FacilityLayoutConsumer) Handle(ctx context.Context, msg kafkago.Message) error {
	return handleConsumedEvent(ctx, msg, c.logger, decodeFacilityLayout,
		ErrInvalidFacilityLayout, "skipping a facility-layout event with an invalid payload",
		"facility-layout event",
		func(req usecases.FacilityLayoutRequest) string { return req.EventId },
		c.apply.Execute)
}
