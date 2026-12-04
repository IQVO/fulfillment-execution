package kafka

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

const mfcTypePrefix = "com.warehouse.wes.material-flow-control."

// mfcCE builds a raw CloudEvents 1.0 structured message the way
// material-flow-control publishes it.
func mfcCE(t *testing.T, id, typ string, data map[string]any) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"specversion": "1.0", "id": id, "source": "/warehouse/material-flow-control",
		"type": typ, "subject": "to-1", "time": "2026-12-04T10:00:00Z",
		"datacontenttype": "application/json", "data": data,
	})
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	return raw
}

func mfcData(kind usecases.TransportFactKind) map[string]any {
	d := map[string]any{"transport_request_id": "t1-attempt-1", "container_id": "TOTE-1"}
	at := "2026-12-04T10:00:00Z"
	switch kind {
	case usecases.TransportFactAccepted:
		d["transport_order_id"], d["accepted_at"] = "to-1", at
	case usecases.TransportFactRejected:
		d["reason"], d["rejected_at"] = "UNKNOWN_CONTAINER", at
	case usecases.TransportFactArrived:
		d["transport_order_id"], d["station_id"], d["queue_position"], d["arrived_at"] = "to-1", "PK1", 2, at
	case usecases.TransportFactCompleted:
		d["transport_order_id"], d["completed_at"] = "to-1", at
	case usecases.TransportFactFailed:
		d["transport_order_id"], d["reason"], d["failed_at"] = "to-1", "SUBSYSTEM_FAULT", at
	}
	return d
}

var mfcDeclared = map[usecases.TransportFactKind]string{
	usecases.TransportFactAccepted:  TypeTransportAccepted,
	usecases.TransportFactRejected:  TypeTransportRejected,
	usecases.TransportFactArrived:   TypeContainerArrived,
	usecases.TransportFactCompleted: TypeTransportCompleted,
	usecases.TransportFactFailed:    TypeTransportFailed,
}

func TestDeclaredTypesAreTheFullPinnedTypes(t *testing.T) {
	want := map[usecases.TransportFactKind]string{
		usecases.TransportFactAccepted:  mfcTypePrefix + "transportorder.TransportAccepted",
		usecases.TransportFactRejected:  mfcTypePrefix + "transportrequest.TransportRejected",
		usecases.TransportFactArrived:   mfcTypePrefix + "transportorder.ContainerArrivedAtStation",
		usecases.TransportFactCompleted: mfcTypePrefix + "transportorder.TransportCompleted",
		usecases.TransportFactFailed:    mfcTypePrefix + "transportorder.TransportFailed",
	}
	for kind, typ := range want {
		if mfcDeclared[kind] != typ {
			t.Errorf("%s declared as %q, want %q", kind, mfcDeclared[kind], typ)
		}
	}
}

func TestDecodeMaterialFlowFact_EachTypeMapsToItsKind(t *testing.T) {
	for kind, typ := range mfcDeclared {
		t.Run(string(kind), func(t *testing.T) {
			f, ok, err := decodeMaterialFlowFact(mfcCE(t, "ce-1", typ, mfcData(kind)))
			if err != nil || !ok {
				t.Fatalf("decode = (ok=%v, err=%v), want ok", ok, err)
			}
			if f.Kind != kind || f.EventID != "ce-1" || f.RequestID != "t1-attempt-1" || f.At.IsZero() {
				t.Fatalf("fact = %+v", f)
			}
		})
	}
}

func TestDecodeMaterialFlowFact_CarriesTheKindsFields(t *testing.T) {
	f, _, _ := decodeMaterialFlowFact(mfcCE(t, "a", TypeTransportAccepted, mfcData(usecases.TransportFactAccepted)))
	if f.OrderID != "to-1" {
		t.Errorf("accepted OrderID = %q, want to-1", f.OrderID)
	}
	d := mfcData(usecases.TransportFactRejected)
	d["detail"] = "no such tote"
	f, _, _ = decodeMaterialFlowFact(mfcCE(t, "r", TypeTransportRejected, d))
	if f.Reason != "UNKNOWN_CONTAINER" || f.Detail != "no such tote" {
		t.Errorf("rejected = %+v", f)
	}
	f, _, _ = decodeMaterialFlowFact(mfcCE(t, "f", TypeTransportFailed, mfcData(usecases.TransportFactFailed)))
	if f.Reason != "SUBSYSTEM_FAULT" || f.OrderID != "to-1" {
		t.Errorf("failed = %+v", f)
	}
	wantAt := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	if !f.At.Equal(wantAt) {
		t.Errorf("At = %v, want %v", f.At, wantAt)
	}
}

func TestDecodeMaterialFlowFact_OtherTypesAreIgnored(t *testing.T) {
	for _, typ := range []string{
		mfcTypePrefix + "containertrack.ContainerSentToClarification",
		mfcTypePrefix + "subsystemcapacity.SubsystemCapacityChanged",
		mfcTypePrefix + "arearestriction.AreaRestricted",
		mfcTypePrefix + "transportorder.SomethingNew",
	} {
		f, ok, err := decodeMaterialFlowFact(mfcCE(t, "x", typ, map[string]any{"anything": 1}))
		if ok || err != nil || f != (usecases.TransportFact{}) {
			t.Errorf("%s = (%+v, ok=%v, err=%v), want ignored", typ, f, ok, err)
		}
	}
}

func TestDecodeMaterialFlowFact_NotACloudEvent(t *testing.T) {
	if _, _, err := decodeMaterialFlowFact([]byte(`{"transport_request_id":"x"}`)); !errors.Is(err, cloudevents.ErrNotCloudEvent) {
		t.Fatalf("err = %v, want ErrNotCloudEvent", err)
	}
}

func TestDecodeMaterialFlowFact_RequiredFieldsAreEnforced(t *testing.T) {
	required := map[usecases.TransportFactKind][]string{
		usecases.TransportFactAccepted:  {"transport_order_id", "transport_request_id", "container_id", "accepted_at"},
		usecases.TransportFactRejected:  {"transport_request_id", "container_id", "reason", "rejected_at"},
		usecases.TransportFactArrived:   {"transport_order_id", "transport_request_id", "container_id", "station_id", "queue_position", "arrived_at"},
		usecases.TransportFactCompleted: {"transport_order_id", "transport_request_id", "container_id", "completed_at"},
		usecases.TransportFactFailed:    {"transport_order_id", "transport_request_id", "container_id", "reason", "failed_at"},
	}
	for kind, fields := range required {
		for _, field := range fields {
			for mode, mutate := range map[string]func(map[string]any){
				"missing": func(d map[string]any) { delete(d, field) },
				"null":    func(d map[string]any) { d[field] = nil },
				"blank": func(d map[string]any) {
					if _, isStr := d[field].(string); isStr {
						d[field] = ""
					} else {
						delete(d, field)
					}
				},
			} {
				t.Run(string(kind)+"/"+field+"/"+mode, func(t *testing.T) {
					d := mfcData(kind)
					mutate(d)
					_, _, err := decodeMaterialFlowFact(mfcCE(t, "bad", mfcDeclared[kind], d))
					if !errors.Is(err, ErrInvalidMaterialFlowFact) {
						t.Fatalf("err = %v, want ErrInvalidMaterialFlowFact", err)
					}
				})
			}
		}
	}
}

func TestDecodeMaterialFlowFact_WrongTypesAndBadTimesArePoison(t *testing.T) {
	cases := map[string]func(map[string]any){
		"bad time":       func(d map[string]any) { d["arrived_at"] = "yesterday" },
		"string queue":   func(d map[string]any) { d["queue_position"] = "2" },
		"number request": func(d map[string]any) { d["transport_request_id"] = 7 },
		"zero queue":     func(d map[string]any) { d["queue_position"] = 0 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			d := mfcData(usecases.TransportFactArrived)
			mutate(d)
			if _, _, err := decodeMaterialFlowFact(mfcCE(t, "bad", TypeContainerArrived, d)); !errors.Is(err, ErrInvalidMaterialFlowFact) {
				t.Fatalf("err = %v, want ErrInvalidMaterialFlowFact", err)
			}
		})
	}
}

func TestDecodeMaterialFlowFact_OptionalFieldsAreTolerant(t *testing.T) {
	d := mfcData(usecases.TransportFactFailed)
	d["subsystem_reason"], d["container_location"], d["purpose"], d["a_future_field"] = "ROBOT_BLOCKED", "PK1", "PICK", map[string]any{"x": 1}
	if _, ok, err := decodeMaterialFlowFact(mfcCE(t, "ok", TypeTransportFailed, d)); err != nil || !ok {
		t.Fatalf("optional and unknown fields = (ok=%v, err=%v), want ok", ok, err)
	}
	a := mfcData(usecases.TransportFactAccepted)
	for _, k := range []string{"purpose", "priority", "due_by", "source", "destination", "legs_planned"} {
		delete(a, k)
	}
	if _, ok, err := decodeMaterialFlowFact(mfcCE(t, "ok2", TypeTransportAccepted, a)); err != nil || !ok {
		t.Fatalf("accepted without pin-required-but-unused fields = (ok=%v, err=%v), want ok", ok, err)
	}
}

// Every enum value the pin shows is accepted and passed through verbatim;
// an unknown reason is also accepted (the policy decides, never the wire).
func TestDecodeMaterialFlowFact_EveryPinnedReasonIsAccepted(t *testing.T) {
	rejected := []string{"UNKNOWN_CONTAINER", "CONTAINER_BUSY", "DESTINATION_UNREACHABLE", "SUBSYSTEM_UNAVAILABLE", "A_NEW_CAUSE"}
	failed := []string{"CLARIFICATION", "SUBSYSTEM_FAULT", "CANCELLED", "TIMEOUT", "A_NEW_CAUSE"}
	for _, r := range rejected {
		d := mfcData(usecases.TransportFactRejected)
		d["reason"] = r
		f, ok, err := decodeMaterialFlowFact(mfcCE(t, "r-"+r, TypeTransportRejected, d))
		if err != nil || !ok || f.Reason != r {
			t.Errorf("rejected %s = (%+v, ok=%v, err=%v)", r, f, ok, err)
		}
	}
	for _, r := range failed {
		d := mfcData(usecases.TransportFactFailed)
		d["reason"] = r
		f, ok, err := decodeMaterialFlowFact(mfcCE(t, "f-"+r, TypeTransportFailed, d))
		if err != nil || !ok || f.Reason != r {
			t.Errorf("failed %s = (%+v, ok=%v, err=%v)", r, f, ok, err)
		}
	}
}
