package kafka

import (
	"context"
	"fmt"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
)

// The dead-letter headers never quote the payload values the cause carries.
func TestDeadLetterHeadersCarryNoPayloadValues(t *testing.T) {
	sink := &captureSink{}
	c := &Consumer{DeadLetter: sink}
	c.SendToDeadLetter(context.Background(), kafkago.Message{Topic: "t"},
		contractError{fmt.Errorf("pick of work unit %q", "s3cret")})
	if len(sink.msgs) != 1 {
		t.Fatalf("dead letters = %d", len(sink.msgs))
	}
	for _, h := range sink.msgs[0].Headers {
		if strings.Contains(string(h.Value), "s3cret") {
			t.Errorf("header %s = %q", h.Key, h.Value)
		}
	}
}
