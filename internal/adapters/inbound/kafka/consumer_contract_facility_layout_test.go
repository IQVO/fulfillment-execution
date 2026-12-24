package kafka_test

// Event consumer contract tests (E1-E4) for the facility-layout edge: this
// repo keeps a local copy of the aisle access profiles and the slot handling
// units (ADR 0073) off facility-layout's topic warehouse.facility.events
// (kafka.FacilityLayoutTopic, wired by cmd/execution/layout_copy.go). The
// contract the consumer validates against is the PINNED copy of
// facility-layout's apis/asyncapi.yaml (testdata/facility-layout.asyncapi.yaml,
// registered in contracts/pinned.json; the pinned-contracts CI job fails when
// the copy drifts from IQVO/facility-layout@develop).
//
// Golden fixtures come from the producer spec's OWN examples. Two of the four
// applied messages have no example carrying the field this consumer reads
// (LocationSlotHandlingUnitDeclared has none; LocationSlotRegistered's do not
// carry the optional handlingUnit): those fixtures are built from the spec's
// own envelope constants and enums, never from this repo's constants.

import (
	"context"
	"testing"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/layoutcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// facilityLayoutMessages maps each CloudEvents type this repo applies to the
// components/messages key of the producer's pinned spec.
var facilityLayoutMessages = map[string]string{
	kafka.TypeAisleAccessProfileDeclared:       "aisleAccessProfileDeclared",
	kafka.TypeLocationSlotRegistered:           "locationSlotRegistered",
	kafka.TypeLocationSlotHandlingUnitDeclared: "locationSlotHandlingUnitDeclared",
	kafka.TypeLocationSlotDecommissioned:       "locationSlotDecommissioned",
}

func layoutContractConsumer(store *layoutcopy.MemoryStore) *kafka.FacilityLayoutConsumer {
	return kafka.NewFacilityLayoutConsumerFromReader(nil, kafka.FacilityLayoutTopic,
		&usecases.ApplyFacilityLayoutEvent{Processed: memory.NewProcessedEventsRepo(), Copy: store}, contractLogger)
}

func facilityLayoutExamples(t *testing.T, key string) []pinnedExample {
	t.Helper()
	return loadPinnedAsyncAPI(t, pinnedFacilityLayoutSpec).message(t, key).Examples
}

// findSchemaProperty returns the schema of property name wherever the message
// payload nests it (allOf overlays), or nil.
func findSchemaProperty(node any, name string) map[string]any {
	switch v := node.(type) {
	case map[string]any:
		if props, ok := v["properties"].(map[string]any); ok {
			if p, ok := props[name].(map[string]any); ok {
				return p
			}
		}
		for _, child := range v {
			if p := findSchemaProperty(child, name); p != nil {
				return p
			}
		}
	case []any:
		for _, child := range v {
			if p := findSchemaProperty(child, name); p != nil {
				return p
			}
		}
	}
	return nil
}

func enumOf(t *testing.T, key, property string) []string {
	t.Helper()
	msg := loadPinnedAsyncAPI(t, pinnedFacilityLayoutSpec).message(t, key)
	p := findSchemaProperty(msg.Payload, property)
	if p == nil {
		t.Fatalf("pinned spec: message %s has no property %s", key, property)
	}
	raw, ok := p["enum"].([]any)
	if !ok {
		// levelAccess carries its enum on additionalProperties
		if ap, ok := p["additionalProperties"].(map[string]any); ok {
			raw, _ = ap["enum"].([]any)
		}
	}
	var out []string
	for _, v := range raw {
		if s, ok := v.(string); ok {
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		t.Fatalf("pinned spec: %s.%s documents no enum", key, property)
	}
	return out
}

// envelopeFor builds a golden envelope for message key from the spec's own
// constants (type, dataschema) plus the identity the spec's examples use.
func envelopeFor(t *testing.T, key string, data map[string]any) map[string]any {
	t.Helper()
	doc := loadPinnedAsyncAPI(t, pinnedFacilityLayoutSpec)
	consts := doc.payloadConsts(t, doc.message(t, key).Payload)
	if consts["type"] == "" || consts["dataschema"] == "" {
		t.Fatalf("pinned spec: message %s pins no type/dataschema const", key)
	}
	data["eventName"] = doc.message(t, key).Name
	data["eventType"] = consts["type"]
	data["occurredAt"] = "2026-12-01T08:00:00Z"
	return map[string]any{
		"specversion": "1.0", "id": "3f2504e0-4f89-41d3-9a0c-0305e82c3301", "source": "/warehouse/facility-layout",
		"type": consts["type"], "subject": "WH1-STOR-AMB-A07-03-06-B", "time": "2026-12-01T08:00:00Z",
		"datacontenttype": "application/json", "dataschema": consts["dataschema"], "data": data,
	}
}

// E1: the topic the reader subscribes to (kafka.FacilityLayoutTopic) is
// documented by the producer's pinned spec as a 'subscribe:' channel whose
// message list carries the exact type of each message this repo applies, each
// bound to the right message.
func TestPinnedAsyncAPICoversSubscriptions_FacilityLayoutEvents(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedFacilityLayoutSpec)
	documented := doc.documentedTypes(t, kafka.FacilityLayoutTopic)
	for typ, key := range facilityLayoutMessages {
		name, ok := documented[typ]
		if !ok {
			t.Errorf("pinned facility-layout spec does not document %s on the %s subscribe channel (documented: %v)", typ, kafka.FacilityLayoutTopic, documented)
			continue
		}
		if name != key {
			t.Errorf("%s is documented as message %q, this test expects %q", typ, name, key)
		}
	}
}

// E2 (aisle): every AisleAccessProfileDeclared example decodes through the
// REAL decode -> ApplyFacilityLayoutEvent path Handle drives and lands in the
// copy with the wire's own facts; a replayed CloudEvents id applies nothing.
func TestGoldenEventsDecode_AisleAccessProfileDeclared(t *testing.T) {
	examples := facilityLayoutExamples(t, "aisleAccessProfileDeclared")
	if len(examples) == 0 {
		t.Fatal("pinned spec documents AisleAccessProfileDeclared without examples")
	}
	for _, ex := range examples {
		t.Run(ex.Name, func(t *testing.T) {
			store := layoutcopy.NewMemoryStore()
			c := layoutContractConsumer(store)
			msg := kafkago.Message{Value: goldenJSON(t, ex.Payload)}
			if err := c.Handle(context.Background(), msg); err != nil {
				t.Fatalf("handle golden example: %v", err)
			}
			assertAisleCopied(t, ex, store)
			if err := c.Handle(context.Background(), msg); err != nil {
				t.Fatalf("redelivery: %v", err)
			}
			assertAisleCopied(t, ex, store)
		})
	}
}

func assertAisleCopied(t *testing.T, ex pinnedExample, store *layoutcopy.MemoryStore) {
	t.Helper()
	data := ex.Payload["data"].(map[string]any)
	class, _ := data["accessClass"].(string)
	levels, _ := data["levelAccess"].(map[string]any)
	p, ok, err := store.AccessProfileOf(context.Background(), data["aisleId"].(string))
	if err != nil {
		t.Fatal(err)
	}
	if class == "" && len(levels) == 0 {
		if ok {
			t.Fatalf("a cleared profile left a row: %+v", p)
		}
		return
	}
	if !ok || p.AccessClass != class || len(p.LevelAccess) != len(levels) {
		t.Fatalf("copy = %+v, %v; the wire says class %q and %d levels", p, ok, class, len(levels))
	}
	for k, v := range levels {
		if p.LevelAccess[k] != v {
			t.Errorf("level %s = %q, the wire says %q", k, p.LevelAccess[k], v)
		}
	}
}

// The producer documents every class of its enum on both the default and the
// per-level map, and bounds the map: the decoder accepts each documented
// value and the documented level key pattern and size.
func TestEveryDocumentedAccessClassAndLevelKeyIsAccepted(t *testing.T) {
	classes := enumOf(t, "aisleAccessProfileDeclared", "accessClass")
	levelClasses := enumOf(t, "aisleAccessProfileDeclared", "levelAccess")
	for _, class := range append(append([]string{}, classes...), levelClasses...) {
		store := layoutcopy.NewMemoryStore()
		raw := envelopeFor(t, "aisleAccessProfileDeclared", map[string]any{
			"aisleId": "WH1-STOR-AMB-A07", "zoneId": "WH1-STOR-AMB", "siteCode": "WH1", "declaredAt": "2026-12-01T08:00:00Z",
			"accessClass": class, "levelAccess": map[string]any{"06": class},
		})
		if err := layoutContractConsumer(store).Handle(context.Background(), kafkago.Message{Value: goldenJSON(t, raw)}); err != nil {
			t.Fatalf("%s: %v", class, err)
		}
		if p, ok, _ := store.AccessProfileOf(context.Background(), "WH1-STOR-AMB-A07"); !ok || p.AccessClass != class || p.LevelAccess["06"] != class {
			t.Errorf("class %s was not copied: %+v, %v", class, p, ok)
		}
	}
	levels := findSchemaProperty(loadPinnedAsyncAPI(t, pinnedFacilityLayoutSpec).message(t, "aisleAccessProfileDeclared").Payload, "levelAccess")
	if levels["maxProperties"] != 64 {
		t.Errorf("the spec bounds levelAccess at %v, the decoder bounds it at 64", levels["maxProperties"])
	}
	if names, _ := levels["propertyNames"].(map[string]any); names["pattern"] != "^[A-Z0-9]+$" {
		t.Errorf("the spec's level key pattern is %v, the decoder expects ^[A-Z0-9]+$", names["pattern"])
	}
}

// E2 (slots): LocationSlotHandlingUnitDeclared (no example in the spec: built
// from the spec's envelope consts and its handlingUnit enum),
// LocationSlotRegistered (the spec's examples carry no unit and copy nothing;
// the same example with the optional unit added does) and
// LocationSlotDecommissioned (the spec's example) land in the copy.
func TestGoldenEventsDecode_LocationSlotEvents(t *testing.T) {
	units := enumOf(t, "locationSlotHandlingUnitDeclared", "handlingUnit")
	t.Run("declared, every documented unit", func(t *testing.T) { assertEveryUnitDeclared(t, units) })
	t.Run("registered examples carry no unit and copy nothing", assertRegisteredExamplesCopyNothing)
	t.Run("registered with the optional unit", func(t *testing.T) { assertRegisteredWithUnit(t, units[len(units)-1]) })
	t.Run("decommissioned removes the row", func(t *testing.T) { assertDecommissionedRemoves(t, units[0]) })
}

func assertEveryUnitDeclared(t *testing.T, units []string) {
	t.Helper()
	const code = "WH1-STOR-AMB-A07-03-06-B"
	for _, unit := range units {
		store := layoutcopy.NewMemoryStore()
		raw := envelopeFor(t, "locationSlotHandlingUnitDeclared", map[string]any{"locationCode": code, "handlingUnit": unit, "declaredAt": "2026-12-01T08:00:00Z"})
		if err := layoutContractConsumer(store).Handle(context.Background(), kafkago.Message{Value: goldenJSON(t, raw)}); err != nil {
			t.Fatalf("%s: %v", unit, err)
		}
		if got, ok, _ := store.HandlingUnitOf(context.Background(), code); !ok || got != unit {
			t.Errorf("unit %s copied as %q, %v", unit, got, ok)
		}
	}
}

func assertRegisteredExamplesCopyNothing(t *testing.T) {
	for _, ex := range facilityLayoutExamples(t, "locationSlotRegistered") {
		store := layoutcopy.NewMemoryStore()
		if err := layoutContractConsumer(store).Handle(context.Background(), kafkago.Message{Value: goldenJSON(t, ex.Payload)}); err != nil {
			t.Fatalf("%s: %v", ex.Name, err)
		}
		if _, ok, _ := store.HandlingUnitOf(context.Background(), ex.Payload["subject"].(string)); ok {
			t.Errorf("%s: a slot registered without a unit left a row", ex.Name)
		}
	}
}

func assertRegisteredWithUnit(t *testing.T, unit string) {
	store := layoutcopy.NewMemoryStore()
	ex := clonePayload(facilityLayoutExamples(t, "locationSlotRegistered")[2].Payload)
	ex["data"].(map[string]any)["handlingUnit"] = unit
	if err := layoutContractConsumer(store).Handle(context.Background(), kafkago.Message{Value: goldenJSON(t, ex)}); err != nil {
		t.Fatal(err)
	}
	if got, ok, _ := store.HandlingUnitOf(context.Background(), ex["subject"].(string)); !ok || got != unit {
		t.Errorf("registered unit copied as %q, %v", got, ok)
	}
}

func assertDecommissionedRemoves(t *testing.T, unit string) {
	ctx := context.Background()
	ex := facilityLayoutExamples(t, "locationSlotDecommissioned")[0]
	subject := ex.Payload["subject"].(string)
	store := layoutcopy.NewMemoryStore()
	c := layoutContractConsumer(store)
	declared := envelopeFor(t, "locationSlotHandlingUnitDeclared", map[string]any{"locationCode": subject, "handlingUnit": unit, "declaredAt": "2026-01-01T00:00:00Z"})
	declared["id"] = "11111111-1111-4111-8111-111111111111"
	if err := c.Handle(ctx, kafkago.Message{Value: goldenJSON(t, declared)}); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := store.HandlingUnitOf(ctx, subject); !ok {
		t.Fatal("the unit was not copied before the decommission")
	}
	if err := c.Handle(ctx, kafkago.Message{Value: goldenJSON(t, ex.Payload)}); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := store.HandlingUnitOf(ctx, subject); ok {
		t.Error("a decommissioned slot left a row")
	}
}

// E3: every golden fixture of every applied type carries the fleet-mandatory
// CloudEvents 1.0 envelope with the producer's identity, and the pinned spec's
// envelope schema requires those attributes.
func TestCloudEventsEnvelopeInvariants_FacilityLayout(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedFacilityLayoutSpec)
	for typ, key := range facilityLayoutMessages {
		msg := doc.message(t, key)
		for _, ex := range msg.Examples {
			assertFacilityLayoutEnvelope(t, typ, msg.Name, ex)
		}
		required := doc.envelopeRequired(t, msg.Payload)
		for _, attr := range []string{"specversion", "id", "source", "type", "subject", "time", "datacontenttype", "dataschema", "data"} {
			if !required[attr] {
				t.Errorf("pinned spec's %s envelope does not require %q", key, attr)
			}
		}
	}
	if doc.DefaultContentType != "application/cloudevents+json" {
		t.Errorf("pinned spec defaultContentType %q, want application/cloudevents+json", doc.DefaultContentType)
	}
}

func assertFacilityLayoutEnvelope(t *testing.T, typ, name string, ex pinnedExample) {
	t.Helper()
	evt, err := cloudevents.Decode(goldenJSON(t, ex.Payload))
	if err != nil {
		t.Fatalf("decode %s example %s: %v", typ, ex.Name, err)
	}
	if evt.SpecVersion() != cloudevents.SpecVersion || evt.ID() == "" || evt.Subject() == "" || evt.Time().IsZero() {
		t.Errorf("%s/%s: specversion, id, subject and time must all be present", typ, ex.Name)
	}
	if evt.Type() != typ || evt.Source() != "/warehouse/facility-layout" || evt.DataMediaType() != cloudevents.DataContentType {
		t.Errorf("%s/%s: type %q, source %q, datacontenttype %q", typ, ex.Name, evt.Type(), evt.Source(), evt.DataMediaType())
	}
	if want := "urn:warehouse:facility-layout:events:" + name + ":v1"; evt.DataSchema() != want {
		t.Errorf("%s/%s: dataschema %q, want %q", typ, ex.Name, evt.DataSchema(), want)
	}
}

// E4: the topic carries the whole Published Language. Unknown ADDITIVE data
// attributes must not fail the decode or the apply; every OTHER documented
// type (its own examples) is skipped without an error and changes nothing; a
// flat message is a deterministic decode error wrapping ErrNotCloudEvent.
func TestUnknownAttributesAndOtherTypesTolerated_FacilityLayout(t *testing.T) {
	ctx := context.Background()
	store := layoutcopy.NewMemoryStore()
	c := layoutContractConsumer(store)

	tolerant := clonePayload(facilityLayoutExamples(t, "aisleAccessProfileDeclared")[0].Payload)
	data := tolerant["data"].(map[string]any)
	data["futureAdditiveField"] = "unknown-to-this-consumer"
	data["nestedExtension"] = map[string]any{"deep": []any{1, "two"}}
	if err := c.Handle(ctx, kafkago.Message{Value: goldenJSON(t, tolerant)}); err != nil {
		t.Fatalf("handle with unknown data attributes: %v", err)
	}
	if _, ok, _ := store.AccessProfileOf(ctx, data["aisleId"].(string)); !ok {
		t.Error("unknown data attributes changed the outcome")
	}

	doc := loadPinnedAsyncAPI(t, pinnedFacilityLayoutSpec)
	skipped := 0
	for _, key := range doc.subscribeMessageRefs(t, kafka.FacilityLayoutTopic) {
		typ := doc.payloadConsts(t, doc.message(t, key).Payload)["type"]
		if _, applied := facilityLayoutMessages[typ]; applied {
			continue
		}
		for _, ex := range doc.message(t, key).Examples {
			fresh := layoutcopy.NewMemoryStore()
			if err := layoutContractConsumer(fresh).Handle(ctx, kafkago.Message{Value: goldenJSON(t, ex.Payload)}); err != nil {
				t.Errorf("a %s must be skipped, not an error: %v", typ, err)
			}
			skipped++
		}
	}
	if skipped == 0 {
		t.Error("the spec documents no other message with an example: the skip path was not exercised")
	}

	_, err := cloudevents.Decode(goldenJSON(t, map[string]any{"aisleId": "WH1-STOR-AMB-A07", "accessClass": "VNA"}))
	if err == nil {
		t.Error("a flat message decoded as a CloudEvent")
	}
}
