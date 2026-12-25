package kafka_test

// Event consumer contract tests (E1-E4) for the equipment-management edge:
// this repo keeps a local copy of the unit status and the sessions of people
// signed on to units (ADR 0074) off equipment-management's topic
// warehouse.equipment-management.events (kafka.EquipmentTopic, wired by
// cmd/execution/equipment_copy.go). The contract the consumer validates
// against is the PINNED copy of equipment-management's apis/asyncapi.yaml
// (testdata/equipment-management.asyncapi.yaml, registered in
// contracts/pinned.json; the pinned-contracts CI job fails when the copy
// drifts from IQVO/equipment-management@develop).
//
// Golden fixtures are the producer spec's OWN examples. The spec is an
// AsyncAPI 3 document: the channel is keyed by a logical name and carries the
// topic in its address.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/memory"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

// equipmentMessages maps each CloudEvents type this repo applies to the
// components/messages key of the producer's pinned spec.
var equipmentMessages = map[string]string{
	kafka.TypeEquipmentSignedOn:            "EquipmentSignedOn",
	kafka.TypeEquipmentSignedOff:           "EquipmentSignedOff",
	kafka.TypeEquipmentAvailabilityChanged: "EquipmentAvailabilityChanged",
}

func equipmentContractConsumer(store *equipmentcopy.MemoryStore) *kafka.EquipmentConsumer {
	return kafka.NewEquipmentConsumerFromReader(nil, kafka.EquipmentTopic,
		&usecases.ApplyEquipmentEvent{Processed: memory.NewProcessedEventsRepo(), Copy: store}, contractLogger)
}

// equipmentChannelMessages returns the components/messages names the channel
// whose address is the topic documents.
func equipmentChannelMessages(t *testing.T, doc *pinnedAsyncAPI, topic string) []string {
	t.Helper()
	for _, ch := range doc.Channels {
		if ch.Address != topic {
			continue
		}
		var names []string
		for _, ref := range ch.Messages {
			names = append(names, refName(t, ref.Ref))
		}
		if len(names) == 0 {
			t.Fatalf("pinned spec's channel for %q lists no messages", topic)
		}
		return names
	}
	t.Fatalf("pinned spec has no channel with address %q", topic)
	return nil
}

func equipmentExamples(t *testing.T, key string) []pinnedExample {
	t.Helper()
	return loadPinnedAsyncAPI(t, pinnedEquipmentSpec).message(t, key).Examples
}

func exampleNamed(t *testing.T, key, name string) pinnedExample {
	t.Helper()
	for _, ex := range equipmentExamples(t, key) {
		if ex.Name == name {
			return ex
		}
	}
	t.Fatalf("pinned spec: message %s has no example %q", key, name)
	return pinnedExample{}
}

// specSchema walks components/schemas by a path of property names.
func specSchema(t *testing.T, doc *pinnedAsyncAPI, schema string, path ...string) map[string]any {
	t.Helper()
	node, ok := doc.Components.Schemas[schema].(map[string]any)
	if !ok {
		t.Fatalf("pinned spec has no schema %s", schema)
	}
	for _, p := range path {
		var next map[string]any
		if props, ok := node["properties"].(map[string]any); ok {
			next, _ = props[p].(map[string]any)
		}
		if next == nil {
			next, _ = node[p].(map[string]any)
		}
		if next == nil {
			t.Fatalf("pinned spec: %s has no %s", schema, strings.Join(path, "."))
		}
		node = next
	}
	return node
}

// asCaps is the expectation, written independently of the decoder: the grants
// of the wire, as published (the producer follows the vocabulary owner, so
// nothing is rewritten).
func asCaps(raw ...any) shared.CapabilitySet {
	out := shared.NewCapabilitySet()
	for _, v := range raw {
		out[shared.Capability(v.(string))] = struct{}{}
	}
	return out
}

func handleExample(t *testing.T, c *kafka.EquipmentConsumer, ex pinnedExample) {
	t.Helper()
	if err := c.Handle(context.Background(), kafkago.Message{Value: goldenJSON(t, ex.Payload)}); err != nil {
		t.Fatalf("handle golden example %s: %v", ex.Name, err)
	}
}

func instantOf(t *testing.T, data map[string]any, key string) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339, data[key].(string))
	if err != nil {
		t.Fatalf("parse %s: %v", key, err)
	}
	return at
}

// E1: the topic the reader subscribes to (kafka.EquipmentTopic) is the
// address of a channel of the producer's pinned spec whose message list
// carries the exact type of each message this repo applies, each bound to the
// right message.
func TestPinnedAsyncAPICoversSubscriptions_EquipmentEvents(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedEquipmentSpec)
	documented := map[string]string{}
	for _, name := range equipmentChannelMessages(t, doc, kafka.EquipmentTopic) {
		documented[doc.payloadConsts(t, doc.message(t, name).Payload)["type"]] = name
	}
	for typ, key := range equipmentMessages {
		name, ok := documented[typ]
		if !ok {
			t.Errorf("pinned equipment-management spec does not document %s on %s (documented: %v)", typ, kafka.EquipmentTopic, documented)
			continue
		}
		if name != key {
			t.Errorf("%s is documented as message %q, this test expects %q", typ, name, key)
		}
	}
}

// The producer's spec no longer pins a pattern on `capabilities` (its schema
// gate cannot add one): the grammar is stated in words and enforced by the
// producer, so this consumer validates it itself. This test holds the spec to
// both halves: no pattern is pinned (a producer that pins one again, in a
// grammar this decoder does not check, must be looked at), and the description
// still states the grammar the decoder implements. It also pins the shape of
// the version.
func TestPinnedAsyncAPI_CapabilityGrammarIsStatedInWordsAndPinnedNowhere(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedEquipmentSpec)
	field := specSchema(t, doc, "EquipmentSignedOnData", "capabilities")
	items := specSchema(t, doc, "EquipmentSignedOnData", "capabilities", "items")
	if _, pinned := items["pattern"]; pinned {
		t.Errorf("the spec pins a pattern %v on a capability again: review the decoder's grammar against it", items["pattern"])
	}
	text, _ := field["description"].(string)
	itemText, _ := items["description"].(string)
	for _, want := range []string{"access:<CLASS>", "upper-case", "LIFT_HIGH", "hu:<unit>", "equip:<type code>", "lower case", "a-z 0-9 and hyphen"} {
		if !strings.Contains(text+" "+itemText, want) {
			t.Errorf("the spec's description of a capability no longer says %q: the decoder's grammar may have drifted", want)
		}
	}
	for _, schema := range []string{"EquipmentSignedOnData", "EquipmentSignedOffData", "EquipmentAvailabilityChangedData"} {
		v := specSchema(t, doc, schema, "version")
		if v["type"] != "integer" || v["minimum"] != 1 {
			t.Errorf("%s.version = %v, the decoder expects an integer of at least 1", schema, v)
		}
	}
}

// E2 (sign-on): every EquipmentSignedOn example decodes through the REAL
// decode -> ApplyEquipmentEvent path Handle drives and lands in the copy with
// the wire's own facts; a replayed CloudEvents id applies nothing.
func TestGoldenEventsDecode_EquipmentSignedOn(t *testing.T) {
	examples := equipmentExamples(t, "EquipmentSignedOn")
	if len(examples) == 0 {
		t.Fatal("pinned spec documents EquipmentSignedOn without examples")
	}
	for _, ex := range examples {
		t.Run(ex.Name, func(t *testing.T) {
			store := equipmentcopy.NewMemoryStore()
			c := equipmentContractConsumer(store)
			data := ex.Payload["data"].(map[string]any)
			handleExample(t, c, ex)
			handleExample(t, c, ex) // redelivery
			start := instantOf(t, data, "started_at")
			stationId, hasStation := data["station_id"].(string)
			got, _ := store.GrantsFor(context.Background(), shared.StationId(stationId), station.OccupantId(data["associate_id"].(string)), start.Add(time.Second))
			if hasStation {
				if want := asCaps(data["capabilities"].([]any)...); len(got) != len(want) || !got.HasAll(want) {
					t.Fatalf("the occupant holds %v, the wire says %v", got, want)
				}
			} else if len(got) != 0 {
				t.Fatalf("a sign-on without a station granted %v", got)
			}
			st, v, ok, _ := store.UnitStatusOf(context.Background(), data["unit_id"].(string))
			if !ok || st != data["unit_status"] || float64(v) != float64(data["version"].(int)) {
				t.Fatalf("unit = %q v%d ok=%v; the wire says %v v%v", st, v, ok, data["unit_status"], data["version"])
			}
		})
	}
}

// E2 (sign-off): the spec's sign-off examples end the session their sign-on
// example opened, and carry the unit status after the command.
func TestGoldenEventsDecode_EquipmentSignedOff(t *testing.T) {
	for _, pair := range [][2]string{{"signed-on", "signed-off"}, {"without-station", "unit-out-of-service"}} {
		on, off := exampleNamed(t, "EquipmentSignedOn", pair[0]), exampleNamed(t, "EquipmentSignedOff", pair[1])
		t.Run(pair[1], func(t *testing.T) {
			store := equipmentcopy.NewMemoryStore()
			c := equipmentContractConsumer(store)
			onData, offData := on.Payload["data"].(map[string]any), off.Payload["data"].(map[string]any)
			if onData["session_id"] != offData["session_id"] {
				t.Fatalf("the spec pairs sessions %v and %v, this test needs one session", onData["session_id"], offData["session_id"])
			}
			handleExample(t, c, on)
			handleExample(t, c, off)
			handleExample(t, c, off) // redelivery
			ended := instantOf(t, offData, "ended_at")
			if st, v, ok, _ := store.UnitStatusOf(context.Background(), offData["unit_id"].(string)); !ok || st != offData["unit_status"] || float64(v) != float64(offData["version"].(int)) {
				t.Fatalf("unit = %q v%d ok=%v; the wire says %v v%v", st, v, ok, offData["unit_status"], offData["version"])
			}
			if stationId, ok := onData["station_id"].(string); ok {
				who := station.OccupantId(onData["associate_id"].(string))
				if got, _ := store.GrantsFor(context.Background(), shared.StationId(stationId), who, ended.Add(-time.Second)); len(got) == 0 {
					t.Error("the session granted nothing before it ended")
				}
				if got, _ := store.GrantsFor(context.Background(), shared.StationId(stationId), who, ended); len(got) != 0 {
					t.Errorf("the session still grants %v at its end", got)
				}
			}
		})
	}
}

// E2 (availability): every example lands the status and version it carries,
// and every documented status is accepted; only AVAILABLE and IN_USE lend the
// capabilities of an open session.
func TestGoldenEventsDecode_EquipmentAvailabilityChanged(t *testing.T) {
	for _, ex := range equipmentExamples(t, "EquipmentAvailabilityChanged") {
		t.Run(ex.Name, func(t *testing.T) {
			store := equipmentcopy.NewMemoryStore()
			handleExample(t, equipmentContractConsumer(store), ex)
			data := ex.Payload["data"].(map[string]any)
			if st, v, ok, _ := store.UnitStatusOf(context.Background(), data["unit_id"].(string)); !ok || st != data["status"] || float64(v) != float64(data["version"].(int)) {
				t.Fatalf("unit = %q v%d ok=%v; the wire says %v v%v", st, v, ok, data["status"], data["version"])
			}
		})
	}
	doc := loadPinnedAsyncAPI(t, pinnedEquipmentSpec)
	enum, _ := specSchema(t, doc, "EquipmentAvailabilityChangedData", "status")["enum"].([]any)
	if len(enum) == 0 {
		t.Fatal("pinned spec documents no status enum")
	}
	sessionOn := exampleNamed(t, "EquipmentSignedOn", "signed-on")
	for i, raw := range enum {
		status := raw.(string)
		store := equipmentcopy.NewMemoryStore()
		c := equipmentContractConsumer(store)
		handleExample(t, c, sessionOn)
		changed := clonePayload(exampleNamed(t, "EquipmentAvailabilityChanged", "available").Payload)
		changed["id"] = fmt.Sprintf("status-%d", i)
		d := changed["data"].(map[string]any)
		d["status"], d["version"] = status, 90
		handleExample(t, c, pinnedExample{Name: status, Payload: changed})
		data := sessionOn.Payload["data"].(map[string]any)
		got, _ := store.GrantsFor(context.Background(), "S-12", station.OccupantId(data["associate_id"].(string)), instantOf(t, data, "started_at").Add(time.Minute))
		usable := status == "AVAILABLE" || status == "IN_USE"
		if usable != (len(got) > 0) {
			t.Errorf("status %s: the occupant holds %v, usable = %v", status, got, usable)
		}
	}
}

// E3: every golden fixture of every applied type carries the fleet-mandatory
// CloudEvents 1.0 envelope with the producer's identity, and the pinned
// spec's envelope schema requires those attributes.
func TestCloudEventsEnvelopeInvariants_Equipment(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedEquipmentSpec)
	for typ, key := range equipmentMessages {
		msg := doc.message(t, key)
		for _, ex := range msg.Examples {
			assertEquipmentEnvelope(t, typ, msg.Name, ex)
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

func assertEquipmentEnvelope(t *testing.T, typ, name string, ex pinnedExample) {
	t.Helper()
	evt, err := cloudevents.Decode(goldenJSON(t, ex.Payload))
	if err != nil {
		t.Fatalf("decode %s example %s: %v", typ, ex.Name, err)
	}
	if evt.ID() == "" || evt.Subject() == "" || evt.Time().IsZero() {
		t.Errorf("%s/%s: id, subject and time must all be present", typ, ex.Name)
	}
	if evt.Type() != typ || evt.Source() != "/warehouse/equipment-management" || evt.DataMediaType() != cloudevents.DataContentType {
		t.Errorf("%s/%s: type %q, source %q, datacontenttype %q", typ, ex.Name, evt.Type(), evt.Source(), evt.DataMediaType())
	}
	if want := "urn:warehouse:equipment-management:events:" + name + ":v1"; evt.DataSchema() != want {
		t.Errorf("%s/%s: dataschema %q, want %q", typ, ex.Name, evt.DataSchema(), want)
	}
}

// E4: the topic carries three more documented types. Unknown ADDITIVE data
// attributes must not fail the decode or the apply; every OTHER documented
// type (its own examples) is skipped without an error and changes nothing; a
// flat message is a deterministic decode error wrapping ErrNotCloudEvent.
func TestUnknownAttributesAndOtherTypesTolerated_Equipment(t *testing.T) {
	ctx := context.Background()
	store := equipmentcopy.NewMemoryStore()
	c := equipmentContractConsumer(store)

	tolerant := clonePayload(exampleNamed(t, "EquipmentSignedOn", "signed-on").Payload)
	data := tolerant["data"].(map[string]any)
	data["futureAdditiveField"] = "unknown-to-this-consumer"
	data["nestedExtension"] = map[string]any{"deep": []any{1, "two"}}
	handleExample(t, c, pinnedExample{Name: "tolerant", Payload: tolerant})
	if _, _, ok, _ := store.UnitStatusOf(ctx, data["unit_id"].(string)); !ok {
		t.Error("unknown data attributes changed the outcome")
	}

	doc := loadPinnedAsyncAPI(t, pinnedEquipmentSpec)
	skipped := 0
	for _, key := range equipmentChannelMessages(t, doc, kafka.EquipmentTopic) {
		typ := doc.payloadConsts(t, doc.message(t, key).Payload)["type"]
		if _, applied := equipmentMessages[typ]; applied {
			continue
		}
		for _, ex := range doc.message(t, key).Examples {
			fresh := equipmentcopy.NewMemoryStore()
			handleExample(t, equipmentContractConsumer(fresh), ex)
			if _, _, ok, _ := fresh.UnitStatusOf(ctx, ex.Payload["subject"].(string)); ok {
				t.Errorf("a %s example changed the copy; it must be skipped", typ)
			}
			skipped++
		}
	}
	if skipped < 3 {
		t.Errorf("only %d examples of the three other documented types were skipped: the skip path was not exercised", skipped)
	}
	if _, err := cloudevents.Decode(goldenJSON(t, map[string]any{"unit_id": "u", "status": "IN_USE", "version": 3})); err == nil {
		t.Error("a flat message decoded as a CloudEvent")
	}
}

// The spec's events are applied in the producer's own order too: the whole
// documented sequence, in order, ends with the unit out of service and nobody
// holding anything.
func TestSpecSequenceEndsWithNothingGranted(t *testing.T) {
	store := equipmentcopy.NewMemoryStore()
	c := equipmentContractConsumer(store)
	for _, step := range [][2]string{
		{"EquipmentSignedOn", "signed-on"}, {"EquipmentAvailabilityChanged", "in-use"}, {"EquipmentSignedOff", "signed-off"},
		{"EquipmentAvailabilityChanged", "available"}, {"EquipmentSignedOn", "without-station"},
		{"EquipmentSignedOff", "unit-out-of-service"}, {"EquipmentAvailabilityChanged", "out-of-service"},
	} {
		handleExample(t, c, exampleNamed(t, step[0], step[1]))
	}
	st, v, ok, _ := store.UnitStatusOf(context.Background(), "0194f3c2-7b1a-7c3e-8a5d-000000000001")
	if !ok || st != "OUT_OF_SERVICE" || v != 6 {
		t.Fatalf("unit = %q v%d ok=%v, want OUT_OF_SERVICE v6", st, v, ok)
	}
	if got, _ := store.GrantsFor(context.Background(), "S-12", "A-100", time.Date(2026, 12, 23, 11, 0, 0, 0, time.UTC)); len(got) != 0 {
		t.Errorf("the occupant holds %v after the sequence, want nothing", got)
	}
}
