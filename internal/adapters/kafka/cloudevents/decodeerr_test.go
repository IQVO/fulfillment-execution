package cloudevents_test

import (
	"strings"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/kafka/cloudevents"
)

func TestDataAs_ErrorNeverQuotesThePayload(t *testing.T) {
	type payload struct {
		Count int       `json:"count"`
		At    time.Time `json:"at"`
	}
	for name, data := range map[string]string{
		"wrong type":    `{"count":"jane@example.com"}`,
		"huge number":   `{"count":123456789012345678901234567890}`,
		"bad timestamp": `{"at":"jane@example.com"}`,
		"wrong shape":   `["jane@example.com"]`,
	} {
		t.Run(name, func(t *testing.T) {
			e, err := cloudevents.Decode([]byte(`{"specversion":"1.0","id":"1","source":"/s","type":"t.t","datacontenttype":"application/json","data":` + data + `}`))
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			err = cloudevents.DataAs(e, &payload{})
			if err == nil {
				t.Fatal("want a decode error")
			}
			if s := err.Error(); strings.Contains(s, "jane") || strings.Contains(s, "1234567890") {
				t.Fatalf("error quotes the payload: %s", s)
			}
		})
	}
}

func TestDecode_ErrorNeverQuotesTheEnvelope(t *testing.T) {
	_, err := cloudevents.Decode([]byte(`{"specversion":"1.0","id":"1","source":"/s","type":"t.t","time":"jane@example.com"}`))
	if err == nil || strings.Contains(err.Error(), "jane") {
		t.Fatalf("err = %v, want a non-quoting error", err)
	}
}
