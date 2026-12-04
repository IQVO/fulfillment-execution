package kafka

import (
	"context"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// Dead-letter write retry. On a default auto-create broker the FIRST write
// to a not-yet-existing <topic>.dlq answers "[3] Unknown Topic Or Partition"
// even with AllowAutoTopicCreation (the metadata request creates the topic,
// the write that triggered it is not retried by kafka-go), so the poison
// record would be committed past and lost. The sink retries a bounded number
// of times; the topic exists from the second attempt on.
const (
	deadLetterAttempts = 5
	deadLetterBackoff  = 250 * time.Millisecond
)

// DeadLetterSink retries Writer a bounded number of times and returns the
// last error when every attempt fails (the caller logs it at ERROR).
type DeadLetterSink struct {
	Writer   Writer
	Attempts int
	Backoff  time.Duration
}

// NewDeadLetterSink wraps w with the default bounded retry.
func NewDeadLetterSink(w *kafkago.Writer) *DeadLetterSink {
	return &DeadLetterSink{Writer: w, Attempts: deadLetterAttempts, Backoff: deadLetterBackoff}
}

// WriteMessages implements the consumers' DeadLetterSink.
func (s *DeadLetterSink) WriteMessages(ctx context.Context, msgs ...kafkago.Message) error {
	var err error
	for attempt := 1; attempt <= s.Attempts; attempt++ {
		if err = s.Writer.WriteMessages(ctx, msgs...); err == nil {
			return nil
		}
		if attempt == s.Attempts {
			break
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(attempt) * s.Backoff):
		}
	}
	return err
}
