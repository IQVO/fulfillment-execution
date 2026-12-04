package kafka_test

// Task 5 (plan 05b): the pinned EXAMPLES go through the production
// handler. The loop is scoped to the types THIS consumer declares
// (inboundkafka.MaterialFlowConsumedTypes), never to a count of the
// producer's catalogue: a sibling plan adds five arearestriction types to
// the topic, and wes-work-planning reads SubsystemCapacityChanged. Every
// other message the pin documents must be skipped without effect.

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	kafkago "github.com/segmentio/kafka-go"

	inboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

type contractApplier struct {
	mu    sync.Mutex
	facts []usecases.TransportFact
}

func (a *contractApplier) Execute(_ context.Context, f usecases.TransportFact) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.facts = append(a.facts, f)
	return nil
}

// kindOfType maps a declared full type to the fact kind the use case
// applies (its last segment IS the kind's name).
func kindOfType(typ string) usecases.TransportFactKind {
	return usecases.TransportFactKind(typ[strings.LastIndex(typ, ".")+1:])
}

func TestMaterialFlowControlPinnedExamplesDecodeThroughTheProductionHandler(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedMaterialFlowControlSpec)
	ch := materialFlowControlEventsChannel(t, doc)

	declared := inboundkafka.MaterialFlowConsumedTypes()
	if len(declared) == 0 {
		t.Fatal("the consumer declares no types")
	}
	for _, typ := range declared {
		t.Run(typ, func(t *testing.T) {
			name := string(kindOfType(typ))
			msg := channelMessage(t, doc, ch, name)
			if len(msg.Examples) == 0 {
				t.Fatalf("pin documents %s without examples", name)
			}
			for _, ex := range msg.Examples {
				assertExampleApplies(t, typ, ex)
			}
		})
	}
}

// assertExampleApplies feeds one pinned example to the production handler
// and expects exactly one fact of the declared kind carrying the example's id.
func assertExampleApplies(t *testing.T, typ string, ex pinnedExample) {
	t.Helper()
	name := string(kindOfType(typ))
	if got, _ := ex.Payload["type"].(string); got != typ {
		t.Fatalf("%s example type %q, the consumer declares %q", name, got, typ)
	}
	app := &contractApplier{}
	c := inboundkafka.NewMaterialFlowConsumerFromReader(nil, materialFlowControlTopic, app, nil, nil)
	raw, err := json.Marshal(ex.Payload)
	if err != nil {
		t.Fatalf("marshal example: %v", err)
	}
	if err := c.Handle(context.Background(), kafkago.Message{Topic: materialFlowControlTopic, Value: raw}); err != nil {
		t.Fatalf("%s example %q rejected by the production handler: %v", name, ex.Name, err)
	}
	id, _ := ex.Payload["id"].(string)
	if len(app.facts) != 1 || app.facts[0].Kind != kindOfType(typ) || app.facts[0].EventID != id || app.facts[0].RequestID == "" {
		t.Fatalf("%s example %q applied %+v, want exactly one %s fact with the example's id and a request id", name, ex.Name, app.facts, kindOfType(typ))
	}
}

// Every pin message this consumer does NOT declare — whatever the producer
// catalogue holds today or adds later — is skipped: Handle returns nil and
// nothing is applied.
func TestMaterialFlowControlPinnedUndeclaredTypesAreSkipped(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedMaterialFlowControlSpec)
	ch := materialFlowControlEventsChannel(t, doc)
	declared := map[string]bool{}
	for _, typ := range inboundkafka.MaterialFlowConsumedTypes() {
		declared[string(kindOfType(typ))] = true
	}
	for name := range ch.Messages {
		if declared[name] {
			continue
		}
		t.Run(name, func(t *testing.T) {
			for _, ex := range channelMessage(t, doc, ch, name).Examples {
				app := &contractApplier{}
				c := inboundkafka.NewMaterialFlowConsumerFromReader(nil, materialFlowControlTopic, app, nil, nil)
				raw, _ := json.Marshal(ex.Payload)
				if err := c.Handle(context.Background(), kafkago.Message{Topic: materialFlowControlTopic, Value: raw}); err != nil {
					t.Errorf("undeclared %s example %q: %v, want a silent skip", name, ex.Name, err)
				}
				if len(app.facts) != 0 {
					t.Errorf("undeclared %s example %q applied %+v", name, ex.Name, app.facts)
				}
			}
		})
	}
}

// The consumer's declared types must all exist in the pin: a producer
// rename fails here.
func TestMaterialFlowControlDeclaredTypesExistInThePin(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedMaterialFlowControlSpec)
	ch := materialFlowControlEventsChannel(t, doc)
	for _, typ := range inboundkafka.MaterialFlowConsumedTypes() {
		if _, ok := ch.Messages[string(kindOfType(typ))]; !ok {
			t.Errorf("declared type %s has no message in the pinned channel", typ)
		}
	}
}
