package architecture

// TaskLeaseReleased undoes a state a person relies on ("this task is mine"),
// so it is announced on BOTH topics (ADR 0075): the integration stream and its
// analytics twin. events_fitness_test.go is managed by the harness template
// and holds no both-topics rule, so this test is its own file and covers this
// one event; it is not retroactive for the events that predate it.

import (
	"go/ast"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const leaseReleasedEvent = "TaskLeaseReleased"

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

func TestTaskLeaseReleasedIsPublishedOnBothTopics(t *testing.T) {
	dir := filepath.Join("..", "adapters", "outbound", "kafka")
	for file, fns := range map[string][]string{
		"publisher.go":           {"inIntegrationContract", "Encode"},
		"analytics_publisher.go": {"inAnalyticsContract", "marshalData"},
	} {
		_, f := parseFile(t, filepath.Join(dir, file))
		for _, fn := range fns {
			if !mentionsSharedType(f, fn, leaseReleasedEvent) {
				t.Errorf("%s", archViolation(file, "TaskLeaseReleased is published on both topics (ADR 0075)",
					file+": "+fn+" does not handle shared."+leaseReleasedEvent))
			}
		}
	}
}

func TestTaskLeaseReleasedIsInTheAsyncAPIOnBothChannels(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "apis", "asyncapi.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	spec := string(raw)
	for _, want := range []string{
		"'#/components/messages/TaskLeaseReleased'",
		"'#/components/messages/AnalyticsTaskLeaseReleased'",
		"urn:warehouse:fulfillment-execution:events:TaskLeaseReleased:v1",
		"urn:warehouse:fulfillment-execution:analytics:TaskLeaseReleased:v1",
		"com.warehouse.wes.fulfillment-execution.task.TaskLeaseReleased",
	} {
		if !strings.Contains(spec, want) {
			t.Errorf("%s", archViolation("apis/asyncapi.yaml", "TaskLeaseReleased is documented on both topics (ADR 0075)",
				"apis/asyncapi.yaml does not contain "+want))
		}
	}
}
