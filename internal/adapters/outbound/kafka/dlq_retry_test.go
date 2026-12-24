package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

type flakyWriter struct{ fails, calls int }

func (f *flakyWriter) WriteMessages(context.Context, ...kafkago.Message) error {
	f.calls++
	if f.calls <= f.fails {
		return errors.New("[3] Unknown Topic Or Partition")
	}
	return nil
}

func TestDeadLetterSink_RetriesUntilTheTopicExists(t *testing.T) {
	w := &flakyWriter{fails: 2}
	s := &DeadLetterSink{Writer: w, Attempts: 5, Backoff: time.Millisecond}
	if err := s.WriteMessages(context.Background(), kafkago.Message{}); err != nil || w.calls != 3 {
		t.Fatalf("err=%v calls=%d, want nil after 3", err, w.calls)
	}
}

func TestDeadLetterSink_BoundedAndReturnsTheLastError(t *testing.T) {
	w := &flakyWriter{fails: 99}
	s := &DeadLetterSink{Writer: w, Attempts: 3, Backoff: time.Millisecond}
	if err := s.WriteMessages(context.Background(), kafkago.Message{}); err == nil || w.calls != 3 {
		t.Fatalf("err=%v calls=%d, want an error after exactly 3", err, w.calls)
	}
}

func TestDeadLetterSink_StopsOnCancelledContext(t *testing.T) {
	w := &flakyWriter{fails: 99}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s := &DeadLetterSink{Writer: w, Attempts: 5, Backoff: time.Hour}
	if err := s.WriteMessages(ctx, kafkago.Message{}); err == nil || w.calls != 1 {
		t.Fatalf("err=%v calls=%d, want 1 call then the error", err, w.calls)
	}
}
