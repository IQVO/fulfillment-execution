package kafka

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// MaterialFlowControlTopic is material-flow-control's integration topic
// (its AsyncAPI, channel materialFlowControlEvents).
const MaterialFlowControlTopic = "warehouse.material-flow-control.events"

// Full CloudEvents `type`s of the five facts this consumer declares (plan
// 05b D6). The consumer dispatches on these exact strings; every other type
// on the topic is skipped, whatever the producer adds later.
const (
	TypeTransportAccepted  = "com.warehouse.wes.material-flow-control.transportorder.TransportAccepted"
	TypeTransportRejected  = "com.warehouse.wes.material-flow-control.transportrequest.TransportRejected"
	TypeContainerArrived   = "com.warehouse.wes.material-flow-control.transportorder.ContainerArrivedAtStation"
	TypeTransportCompleted = "com.warehouse.wes.material-flow-control.transportorder.TransportCompleted"
	TypeTransportFailed    = "com.warehouse.wes.material-flow-control.transportorder.TransportFailed"
)

// ErrInvalidMaterialFlowFact marks a CloudEvent of a consumed type whose
// payload breaks the pinned contract (a missing, null or blank required
// field, a wrong JSON type, an unparsable time). It is deterministic: the
// consumer dead-letters it at once, never retries.
var ErrInvalidMaterialFlowFact = errors.New("kafka: invalid material-flow-control fact payload")

const (
	fieldOrderID   = "transport_order_id"
	fieldRequestID = "transport_request_id"
	fieldReason    = "reason"
)

// consumedFact is one consumed type's decode rule: the fact kind and the
// names of the fields it requires beyond the three every fact carries.
type consumedFact struct {
	kind     usecases.TransportFactKind
	requires []string
}

// consumedFacts is the set of types THIS consumer declares. Nothing here
// counts the producer's catalogue.
var consumedFacts = map[string]consumedFact{
	TypeTransportAccepted:  {usecases.TransportFactAccepted, []string{fieldOrderID, "accepted_at"}},
	TypeTransportRejected:  {usecases.TransportFactRejected, []string{fieldReason, "rejected_at"}},
	TypeContainerArrived:   {usecases.TransportFactArrived, []string{fieldOrderID, "station_id", "arrived_at"}},
	TypeTransportCompleted: {usecases.TransportFactCompleted, []string{fieldOrderID, "completed_at"}},
	TypeTransportFailed:    {usecases.TransportFactFailed, []string{fieldOrderID, "reason", "failed_at"}},
}

// atFields names, per kind, the field holding the fact's time.
var atFields = map[usecases.TransportFactKind]string{
	usecases.TransportFactAccepted:  "accepted_at",
	usecases.TransportFactRejected:  "rejected_at",
	usecases.TransportFactArrived:   "arrived_at",
	usecases.TransportFactCompleted: "completed_at",
	usecases.TransportFactFailed:    "failed_at",
}

// decodeMaterialFlowFact decodes raw as a CloudEvents 1.0 event and, when
// its type is one of the five declared, validates the required fields and
// builds the use case's TransportFact. ok=false (nil error) for a valid
// event of any other type. Errors wrap cloudevents.ErrNotCloudEvent or
// ErrInvalidMaterialFlowFact.
//
// Required fields are decoded as raw JSON values, so a missing key, a JSON
// null, a blank string and a wrong type are all told apart from a value.
// Optional fields (purpose, priority, destination, due_by, source, detail,
// subsystem_reason, container_location, ...) and unknown ones are tolerated.
func decodeMaterialFlowFact(raw []byte) (usecases.TransportFact, bool, error) {
	e, err := cloudevents.Decode(raw)
	if err != nil {
		return usecases.TransportFact{}, false, fmt.Errorf("kafka: %w", err)
	}
	rule, ok := consumedFacts[e.Type()]
	if !ok {
		return usecases.TransportFact{}, false, nil
	}
	var data map[string]json.RawMessage
	if err := cloudevents.DataAs(e, &data); err != nil {
		return usecases.TransportFact{}, false, invalidFact(e.ID(), "data: %v", err)
	}
	fact, err := buildFact(e.ID(), rule, data)
	if err != nil {
		return usecases.TransportFact{}, false, err
	}
	return fact, true, nil
}

func buildFact(id string, rule consumedFact, data map[string]json.RawMessage) (usecases.TransportFact, error) {
	req := append([]string{fieldRequestID, "container_id"}, rule.requires...)
	got := make(map[string]string, len(req))
	for _, name := range req {
		s, err := requiredString(data, name)
		if err != nil {
			return usecases.TransportFact{}, invalidFact(id, "%v", err)
		}
		got[name] = s
	}
	if rule.kind == usecases.TransportFactArrived {
		if err := requirePositiveInt(data, "queue_position"); err != nil {
			return usecases.TransportFact{}, invalidFact(id, "%v", err)
		}
	}
	at, err := time.Parse(time.RFC3339Nano, got[atFields[rule.kind]])
	if err != nil {
		return usecases.TransportFact{}, invalidFact(id, "%s: not an RFC 3339 timestamp", atFields[rule.kind])
	}
	return usecases.TransportFact{
		EventID: id, Kind: rule.kind, RequestID: got[fieldRequestID],
		OrderID: got[fieldOrderID], Reason: got[fieldReason],
		Detail: optionalString(data, "detail"), At: at,
	}, nil
}

// requiredString decodes a required string field: present, not null, a JSON
// string, not blank.
func requiredString(data map[string]json.RawMessage, name string) (string, error) {
	v, ok := data[name]
	if !ok || isJSONNull(v) {
		return "", fmt.Errorf("%s is required", name)
	}
	var s string
	if err := json.Unmarshal(v, &s); err != nil {
		return "", fmt.Errorf("%s must be a string", name)
	}
	if strings.TrimSpace(s) == "" {
		return "", fmt.Errorf("%s must not be blank", name)
	}
	return s, nil
}

func requirePositiveInt(data map[string]json.RawMessage, name string) error {
	v, ok := data[name]
	if !ok || isJSONNull(v) {
		return fmt.Errorf("%s is required", name)
	}
	var n int
	if err := json.Unmarshal(v, &n); err != nil || n < 1 {
		return fmt.Errorf("%s must be an integer >= 1", name)
	}
	return nil
}

func isJSONNull(v json.RawMessage) bool { return string(v) == "null" }

// optionalString returns a string field, "" when absent, null or not a string.
func optionalString(data map[string]json.RawMessage, name string) string {
	var s string
	if v, ok := data[name]; ok && json.Unmarshal(v, &s) == nil {
		return s
	}
	return ""
}

func invalidFact(id, format string, args ...any) error {
	return fmt.Errorf("%w: event %s: %s", ErrInvalidMaterialFlowFact, id, fmt.Sprintf(format, args...))
}
