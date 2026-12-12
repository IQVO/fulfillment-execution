package materialflow

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
)

var codeToken = regexp.MustCompile("`([a-z]+(?:-[a-z]+)+)`")

// pinnedClasses reads the replay-class paragraph of the pinned OpenAPI
// (info.description: "FINAL — ...; OUTCOME — ...; RETRYABLE — ...").
func pinnedClasses(t *testing.T, doc map[string]any) map[string]replayClass {
	t.Helper()
	desc := stringOf(mapOf(t, doc, "info"), "description")
	start := strings.Index(desc, "FINAL —")
	end := strings.Index(desc, "2xx answers")
	o, r := strings.Index(desc, "OUTCOME —"), strings.Index(desc, "RETRYABLE —")
	if start < 0 || end < 0 || o < 0 || r < 0 || start >= o || o >= r || r >= end {
		t.Fatalf("the pinned replay-class paragraph changed shape; fix this reader: %q", desc)
	}
	out := map[string]replayClass{}
	for class, seg := range map[replayClass]string{
		classFinal: desc[start:o], classOutcome: desc[o:r], classRetryable: desc[r:end],
	} {
		for _, m := range codeToken.FindAllStringSubmatch(seg, -1) {
			out[m[1]] = class
		}
	}
	return out
}

// The pin is the contract: the client's class for EVERY code equals the
// replay class the producer documents, in both directions.
func TestClientReplayClassesEqualThePinned(t *testing.T) {
	pinned := pinnedClasses(t, loadPinnedOpenAPI(t))
	for code, want := range pinned {
		if got, ok := replayClasses[code]; !ok || got != want {
			t.Errorf("code %q: client class %d (mapped %v), pinned class %d", code, got, ok, want)
		}
	}
	for code := range replayClasses {
		if _, ok := pinned[code]; !ok {
			t.Errorf("client maps %q, the pinned contract does not document it", code)
		}
	}
	if len(pinned) < 19 {
		t.Errorf("pinned catalogue read %d codes, want at least 19: %v", len(pinned), pinned)
	}
}

// Statuses of the routes: each status the client reacts to is documented
// on the route in the pin (create: 202/400/409/410/422/500/503; cancel:
// 200/202/400/404/409/410/500/503), and the cancellation 404 is RETRYABLE
// while the 409 splits (not-cancellable/ended RETRYABLE, key-reused FINAL).
func TestPinnedCancellationResponsesMatchTheClientSplit(t *testing.T) {
	doc := loadPinnedOpenAPI(t)
	cancellation := operation(t, doc, "/transport-requests/{transportRequestId}/cancellation", "post")
	responses := mapOf(t, cancellation, "responses")
	for _, code := range []string{"200", "202", "400", "404", "409", "410", "500", "503"} {
		if _, ok := responses[code]; !ok {
			t.Errorf("cancellation documents no %s response", code)
		}
	}
	notFound := stringOf(mapOf(t, responses, "404"), "description")
	for _, want := range []string{"transport-request-not-found", "RETRYABLE"} {
		if !strings.Contains(notFound, want) {
			t.Errorf("cancellation 404 must say %q, got %q", want, notFound)
		}
	}
	conflict := stringOf(mapOf(t, responses, "409"), "description")
	for _, want := range []string{"transport-not-cancellable", "transport-ended", "RETRYABLE", "idempotency-key-reused", "FINAL"} {
		if !strings.Contains(conflict, want) {
			t.Errorf("cancellation 409 must say %q, got %q", want, conflict)
		}
	}
	// 202 on create answers the TransportOrder with transport_order_id (optional: absent when rejected).
	post := operation(t, doc, "/transport-requests", "post")
	ok202 := mapOf(t, mapOf(t, post, "responses"), "202")
	if !strings.Contains(strings.ToLower(stringOf(ok202, "description")+marshalJSON(ok202)), "transportorder") {
		t.Errorf("202 does not reference TransportOrder: %v", ok202)
	}
	order := component(t, doc, "schemas", "TransportOrder")
	if _, ok := mapOf(t, order, "properties")["transport_order_id"]; !ok {
		t.Errorf("TransportOrder has no transport_order_id")
	}
}

func marshalJSON(v any) string { return fmt.Sprint(v) }
