package architecture

// The two facts of the equipment rule that announce what a person or an order
// relies on, TaskLeaseReleased ("this task is mine" undone, ADR 0076) and
// TaskWaitingForEquipment (a task nobody can claim, ADR 0077), are announced on
// BOTH topics: the integration stream and its analytics twin. events_fitness_test.go
// is managed by the harness template and holds no both-topics rule, so this
// test is its own file and covers exactly the events listed here; it is not
// retroactive for the events that predate it.

import (
	"go/ast"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// bothTopicsEvents is the list this rule covers: the event, the ADR that
// decided it.
var bothTopicsEvents = []struct{ name, adr string }{
	{"TaskLeaseReleased", "ADR 0076"},
	{"TaskWaitingForEquipment", "ADR 0077"},
}

// mentionsSharedType reports whether the file refers to shared.<name> inside
// the body of the named function (a type-switch arm or a literal).
func mentionsSharedType(f *ast.File, fn, name string) bool {
	found := false
	for _, d := range f.Decls {
		fd, ok := d.(*ast.FuncDecl)
		if !ok || fd.Name.Name != fn {
			continue
		}
		ast.Inspect(fd, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == name {
				if id, ok := sel.X.(*ast.Ident); ok && id.Name == "shared" {
					found = true
				}
			}
			return true
		})
	}
	return found
}

func TestEquipmentFactsArePublishedOnBothTopics(t *testing.T) {
	dir := filepath.Join("..", "adapters", "outbound", "kafka")
	for _, ev := range bothTopicsEvents {
		for file, fns := range map[string][]string{
			"publisher.go":           {"inIntegrationContract", "Encode"},
			"analytics_publisher.go": {"inAnalyticsContract", "marshalData"},
		} {
			_, f := parseFile(t, filepath.Join(dir, file))
			for _, fn := range fns {
				if !mentionsSharedType(f, fn, ev.name) {
					t.Errorf("%s", archViolation(file, ev.name+" is published on both topics ("+ev.adr+")",
						file+": "+fn+" does not handle shared."+ev.name))
				}
			}
		}
	}
}

func TestEquipmentFactsAreInTheAsyncAPIOnBothChannels(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "apis", "asyncapi.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	spec := string(raw)
	for _, ev := range bothTopicsEvents {
		for _, want := range []string{
			"'#/components/messages/" + ev.name + "'",
			"'#/components/messages/Analytics" + ev.name + "'",
			"urn:warehouse:fulfillment-execution:events:" + ev.name + ":v1",
			"urn:warehouse:fulfillment-execution:analytics:" + ev.name + ":v1",
			"com.warehouse.wes.fulfillment-execution.task." + ev.name,
		} {
			if !strings.Contains(spec, want) {
				t.Errorf("%s", archViolation("apis/asyncapi.yaml", ev.name+" is documented on both topics ("+ev.adr+")",
					"apis/asyncapi.yaml does not contain "+want))
			}
		}
	}
}

// The event is not silently documented as consumed: it has no consumer yet, and
// the spec says so on the integration message.
func TestEquipmentFactsStateThatNoContextActsOnThemYet(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "apis", "asyncapi.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	spec := string(raw)
	for _, ev := range bothTopicsEvents {
		i := strings.Index(spec, "\n    "+ev.name+":\n")
		if i < 0 {
			continue // reported by the documented-on-both-channels test
		}
		head := spec[i : i+400]
		if !strings.Contains(head, "x-no-consumer-reason") {
			t.Errorf("%s", archViolation("apis/asyncapi.yaml", ev.name+" has no consumer yet and says so ("+ev.adr+")",
				"the message "+ev.name+" carries no x-no-consumer-reason"))
		}
	}
}
