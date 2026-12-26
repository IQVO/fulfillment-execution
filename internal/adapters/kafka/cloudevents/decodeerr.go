package cloudevents

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
)

// DataAs decodes e's data into dst, like e.DataAs, with an error that never
// quotes the payload. The SDK's error embeds the whole `data`, and the json and
// time errors underneath quote values; decode errors reach logs, spans and the
// x-dlq-error header. Only the kind, field and offset are reported.
func DataAs(e ce.Event, dst any) error {
	if err := e.DataAs(dst); err != nil {
		return errors.New(describeDataError(e.Data(), dst))
	}
	return nil
}

// describeDataError re-decodes raw into a scratch value of dst's type to
// classify the failure without using the original error's text.
func describeDataError(raw []byte, dst any) string {
	t := reflect.TypeOf(dst)
	if t == nil || t.Kind() != reflect.Pointer {
		return "undecodable data"
	}
	return describeJSONError(json.Unmarshal(raw, reflect.New(t.Elem()).Interface()))
}

func describeJSONError(err error) string {
	var syntax *json.SyntaxError
	var typ *json.UnmarshalTypeError
	var when *time.ParseError
	switch {
	case errors.As(err, &syntax):
		return fmt.Sprintf("invalid JSON at offset %d", syntax.Offset)
	case errors.As(err, &typ):
		// Value is "number <literal>" for numbers: keep the kind only.
		kind, _, _ := strings.Cut(typ.Value, " ")
		return fmt.Sprintf("field %q: cannot decode a JSON %s into %s (offset %d)", typ.Field, kind, typ.Type, typ.Offset)
	case errors.As(err, &when):
		return "a timestamp is not RFC 3339"
	default:
		return "undecodable data"
	}
}
