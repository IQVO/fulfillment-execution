package kafka

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/cenkalti/backoff/v4"
	kafkago "github.com/segmentio/kafka-go"
)

// copyConsumerLoop is the delivery loop the local-copy consumers share
// (facility-layout ADR 0073, equipment ADR 0074): FetchMessage, handle, then
// CommitMessages. A transient failure retries the SAME message with capped
// backoff and never commits it; a broker read failure is retried with backoff
// and never given up; a message whose handling is interrupted by ctx stays
// uncommitted so the next owner of the partition receives it again.
type copyConsumerLoop struct {
	reader       fetchCommitReader
	topic        string
	logger       *slog.Logger
	retryInitial time.Duration
	retryMax     time.Duration
	// handle processes one message; nil means done with it, an error means
	// retry the same message.
	handle func(context.Context, kafkago.Message) error
	// failure is the log line of a failed handle.
	failure string
}

// run fetches, applies and commits until ctx is cancelled. Broker read
// errors are retried with backoff (never giving up). A message whose
// handling is interrupted by ctx is NOT committed: it is redelivered to the
// next owner of the partition.
func (c *copyConsumerLoop) run(ctx context.Context) error {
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
func (c *copyConsumerLoop) fetchRecovering(ctx context.Context, policy backoff.BackOff) (kafkago.Message, bool) {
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
func (c *copyConsumerLoop) handleUntilDone(ctx context.Context, msg kafkago.Message) bool {
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(c.retryInitial),
		backoff.WithMaxInterval(c.retryMax),
		backoff.WithMaxElapsedTime(0),
	)
	for {
		err := c.handle(ctx, msg)
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		wait := policy.NextBackOff()
		c.logger.ErrorContext(spanContextOf(ctx, err), c.failure,
			"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "retry_in", wait.String(), "error", sanitizeErr(err))
		select {
		case <-ctx.Done():
			return false
		case <-time.After(wait):
		}
	}
}

// Retry bounds for a transient apply failure. The SAME message is retried
// until it succeeds or the consumer is stopped; its offset is never committed
// on failure.
const (
	copyRetryInitialInterval = 200 * time.Millisecond
	copyRetryMaxInterval     = 5 * time.Second
)

// copyConsumer is what the local-copy consumers have in common: the delivery
// loop and the Kafka reader it may own. A brand-new consumer group starts at
// the EARLIEST offset: a copy must see the whole history of its topic, not
// only what is published after the first deploy.
type copyConsumer struct {
	loop   copyConsumerLoop
	closer interface{ Close() error }
}

func newCopyConsumer(reader fetchCommitReader, topic string, logger *slog.Logger, failure string) copyConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return copyConsumer{loop: copyConsumerLoop{
		reader: reader, topic: topic, logger: logger, failure: failure,
		retryInitial: copyRetryInitialInterval, retryMax: copyRetryMaxInterval,
	}}
}

// newGroupedReader opens a kafka-go reader in consumer group groupID. The
// group comes from the environment (never a literal), so an empty one is an
// error that names the variable.
func newGroupedReader(brokers []string, topic, groupID, envVar string) (*kafkago.Reader, error) {
	if groupID == "" {
		return nil, errors.New("kafka: the " + topic + " consumer needs a consumer group (" + envVar + ")")
	}
	return kafkago.NewReader(kafkago.ReaderConfig{
		Brokers: brokers, Topic: topic, GroupID: groupID, StartOffset: kafkago.FirstOffset, MaxWait: readerMaxWait,
	}), nil
}

// Run fetches, applies and commits until ctx is cancelled.
func (c *copyConsumer) Run(ctx context.Context) error { return c.loop.run(ctx) }

// Close releases the underlying Kafka reader (a no-op for an injected one).
func (c *copyConsumer) Close() error {
	if c.closer == nil {
		return nil
	}
	return c.closer.Close()
}

// copySpec says how one local-copy consumer decodes and applies its topic.
type copySpec[R any] struct {
	decode func([]byte) (R, bool, error)
	apply  func(context.Context, R) error
	idOf   func(R) string
	// invalid is the sentinel the decoder wraps for a payload that breaks the
	// pinned contract; such a message is logged as invalidWarn and skipped.
	invalid     error
	invalidWarn string
	// what names an event in an apply failure; failure is the log line of a
	// failed handle.
	what    string
	failure string
}

// CopyConsumer is a local-copy consumer of one topic: the shared delivery loop
// plus the decode and apply of its spec. FacilityLayoutConsumer and
// EquipmentConsumer are its two instantiations.
type CopyConsumer[R any] struct {
	copyConsumer
	spec copySpec[R]
}

func newCopyConsumerFor[R any](reader fetchCommitReader, topic string, logger *slog.Logger, spec copySpec[R]) *CopyConsumer[R] {
	c := &CopyConsumer[R]{copyConsumer: newCopyConsumer(reader, topic, logger, spec.failure), spec: spec}
	c.loop.handle = c.Handle
	return c
}

func newGroupedCopyConsumer[R any](brokers []string, topic, groupID, envVar string, logger *slog.Logger, spec copySpec[R]) (*CopyConsumer[R], error) {
	reader, err := newGroupedReader(brokers, topic, groupID, envVar)
	if err != nil {
		return nil, err
	}
	c := newCopyConsumerFor(reader, topic, logger, spec)
	c.closer = reader
	return c, nil
}

// WithRetryIntervals overrides the transient-failure backoff bounds (tests).
func (c *CopyConsumer[R]) WithRetryIntervals(initial, maxInterval time.Duration) *CopyConsumer[R] {
	c.loop.retryInitial, c.loop.retryMax = initial, maxInterval
	return c
}

// Handle processes one message in a "kafka.consume <topic>" span (parent = the
// producer's span from the headers). It returns nil when the message is done
// with (applied, stale, duplicate, ignored type, or skipped as invalid) and an
// error only for a transient failure worth retrying.
func (c *CopyConsumer[R]) Handle(ctx context.Context, msg kafkago.Message) error {
	return handleConsumedEvent(ctx, msg, c.loop.logger, c.spec.decode, c.spec.invalid, c.spec.invalidWarn, c.spec.what, c.spec.idOf, c.spec.apply)
}
