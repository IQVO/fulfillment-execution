package architecture

// Fitness tests for the anti-corruption rule of ADR 0015 as ADR 0072 applies it to manual equipment.
//
// A task's equipment needs and a station's equipment grants are plain shared.Capability strings in the
// namespaces access:, hu: and equip:. The domain never learns a unit id, a drive id or a command, and the
// one door to automation (EquipmentCommandPort, the material-flow adapter) is untouched. These tests pin
// that, with go/parser only, so they need no extra dependency:
//
//   - TestEquipmentCapabilityLiteralsStayInTheirNamespaces: a Capability built from a string literal in the
//     domain must be in one of the three namespaces (the path vocabulary belongs to process-path-management),
//     and the namespace prefixes are spelled only in shared/capability_namespace.go.
//   - TestEquipmentNeedCodeCarriesNoWCSVocabulary: the files that carry the equipment-need rules mention no
//     WCS token.
//   - TestNothingButCmdImportsTheMaterialFlowAdapter: no package of internal/ reaches the automation door
//     except that adapter itself, so the equipment-need adapters cannot.
//   - TestEquipmentCommandPortIsUnchanged: the port keeps exactly its two transport methods and no
//     capability type crosses it.

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

var equipmentNamespaces = []string{"access:", "hu:", "equip:"}

// namespaceHome is the one file that spells the namespace prefixes.
const namespaceHome = "shared/capability_namespace.go"

func hasEquipmentNamespace(lit string) bool {
	for _, p := range equipmentNamespaces {
		if strings.HasPrefix(lit, p) && len(lit) > len(p) {
			return true
		}
	}
	return false
}

func isCapabilityType(e ast.Expr) bool {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name == "Capability"
	case *ast.SelectorExpr:
		return x.Sel.Name == "Capability"
	}
	return false
}

// stringLit returns the value of a string literal expression.
func stringLit(e ast.Expr) (string, bool) {
	b, ok := e.(*ast.BasicLit)
	if !ok || b.Kind != token.STRING {
		return "", false
	}
	s, err := strconv.Unquote(b.Value)
	return s, err == nil
}

// outsideNamespaces reports a string literal that is not a namespaced capability.
func outsideNamespaces(e ast.Expr) (string, bool) {
	s, ok := stringLit(e)
	return s, ok && !hasEquipmentNamespace(s)
}

type finding struct {
	pos token.Pos
	msg string
}

// capabilityFindings checks one AST node against the two rules (see capabilityLiteralViolations).
func capabilityFindings(n ast.Node, isHome bool) []finding {
	var out []finding
	switch x := n.(type) {
	case *ast.CallExpr: // Capability("...") / shared.Capability("...")
		if len(x.Args) == 1 && isCapabilityType(x.Fun) {
			if s, bad := outsideNamespaces(x.Args[0]); bad {
				out = append(out, finding{x.Pos(), "Capability(" + strconv.Quote(s) + ") is outside access:, hu:, equip:"})
			}
		}
	case *ast.ValueSpec: // const/var c Capability = "..."
		if x.Type != nil && isCapabilityType(x.Type) {
			for _, v := range x.Values {
				if s, bad := outsideNamespaces(v); bad {
					out = append(out, finding{v.Pos(), "typed Capability value " + strconv.Quote(s) + " is outside access:, hu:, equip:"})
				}
			}
		}
	case *ast.BasicLit:
		if s, ok := stringLit(x); ok && !isHome && slices.Contains(equipmentNamespaces, s) {
			out = append(out, finding{x.Pos(), "namespace prefix " + x.Value + " is spelled only in " + namespaceHome + " (use shared.AccessNeed, HandlingNeed, EquipNeed)"})
		}
	}
	return out
}

// capabilityLiteralViolations parses one source and reports (a) a Capability built from a string literal
// outside the three namespaces and (b) a string literal that spells a namespace prefix, unless the file
// is the namespace home. isHome tells the second rule to stand down.
func capabilityLiteralViolations(src, name string, isHome bool) []string {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, name, src, parser.SkipObjectResolution)
	if err != nil {
		return []string{name + ": does not parse: " + err.Error()}
	}
	var out []string
	ast.Inspect(f, func(n ast.Node) bool {
		for _, fd := range capabilityFindings(n, isHome) {
			out = append(out, fset.Position(fd.pos).String()+": "+fd.msg)
		}
		return true
	})
	return out
}

func TestEquipmentCapabilityLiteralsStayInTheirNamespaces(t *testing.T) {
	root := filepath.Join("..", "domain")
	files := goFilesUnder(t, root, false)
	if len(files) == 0 {
		t.Fatal("no domain files found: the walk is broken")
	}
	var bad []string
	for _, path := range files {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		rel, _ := filepath.Rel(root, path)
		bad = append(bad, capabilityLiteralViolations(string(b), path, filepath.ToSlash(rel) == namespaceHome)...)
	}
	if len(bad) > 0 {
		t.Fatalf("ARCHITECTURE VIOLATION (equipment capability vocabulary)\n  %s\n  WHY: equipment needs and grants are plain shared.Capability strings in access:, hu:, equip: (ADR 0072); the path vocabulary is owned by process-path-management and the domain never learns a unit id or a command (ADR 0015).\n  FIX: build equipment capabilities with shared.AccessNeed/HandlingNeed/EquipNeed; do not add a path capability literal to the domain.", strings.Join(bad, "\n  "))
	}
}

func TestEquipmentCapabilityDetector(t *testing.T) {
	const bad = `package x
import "shared"
const c shared.Capability = "pick"
var d = shared.Capability("hazmat")
var e = Capability("access:VNA")
var p = "access:"
`
	got := capabilityLiteralViolations(bad, "x.go", false)
	if len(got) != 3 {
		t.Fatalf("want 3 violations (typed const, conversion, prefix spelling), got %d: %v", len(got), got)
	}
	if got := capabilityLiteralViolations(bad, "home.go", true); len(got) != 2 {
		t.Fatalf("the namespace home may spell the prefix; want 2 violations, got %v", got)
	}
	const ok = `package x
var a = Capability("access:LIFT_HIGH")
var b = shared.Capability("hu:pallet")
var c = Capability("equip:reach-truck")
var d = shared.AccessNeed(class)
`
	if got := capabilityLiteralViolations(ok, "ok.go", false); len(got) != 0 {
		t.Fatalf("namespaced literals and constructors are fine, got %v", got)
	}
	if got := capabilityLiteralViolations("access:", "bad.go", false); len(got) != 1 {
		t.Fatalf("an unparsable file is reported, got %v", got)
	}
}

// wcsToken matches the equipment vocabulary ADR 0015 keeps out of Task, Package and Station.
var wcsToken = regexp.MustCompile(`(?i)\b(chutes?|diverts?|shuttles?|encoders?|drives?)\b`)

// equipmentNeedFiles are the files that carry the equipment-need rules, relative to internal/. A file the
// later steps add is listed here when it lands; a listed file that does not exist yet is skipped.
var equipmentNeedFiles = []string{
	"domain/shared/capability_namespace.go",
	"domain/shared/location_parts.go",
	"domain/task/needs.go",
	"domain/task/lease_release.go",
	"application/ports/equipment_grants.go",
	"application/ports/equipment_copy.go",
	"application/usecases/apply_equipment_event.go",
	"application/usecases/claim_equipment.go",
	"application/usecases/needs_deriver.go",
	"observability/equipment_metrics.go",
}

// equipmentNeedDirs are whole packages of the equipment-need rules, relative to internal/.
var equipmentNeedDirs = []string{
	"domain/equipmentneed",
	"adapters/outbound/layoutcopy",
	"adapters/outbound/equipmentcopy",
}

func wcsViolations(src, name string) []string {
	var out []string
	for i, line := range strings.Split(src, "\n") {
		if m := wcsToken.FindString(line); m != "" {
			out = append(out, name+":"+strconv.Itoa(i+1)+": "+strconv.Quote(m))
		}
	}
	return out
}

func TestEquipmentNeedCodeCarriesNoWCSVocabulary(t *testing.T) {
	var files []string
	for _, f := range equipmentNeedFiles {
		p := filepath.Join("..", filepath.FromSlash(f))
		if _, err := os.Stat(p); err == nil {
			files = append(files, p)
		}
	}
	for _, d := range equipmentNeedDirs {
		p := filepath.Join("..", filepath.FromSlash(d))
		if _, err := os.Stat(p); err == nil {
			files = append(files, goFilesUnder(t, p, false)...)
		}
	}
	if len(files) < 5 {
		t.Fatalf("only %d equipment-need files found: the list is stale (%v)", len(files), files)
	}
	var bad []string
	for _, p := range files {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		bad = append(bad, wcsViolations(string(b), p)...)
	}
	if len(bad) > 0 {
		t.Fatalf("ARCHITECTURE VIOLATION (WCS vocabulary in the equipment-need code)\n  %s\n  WHY: ADR 0015 keeps chutes, diverts, shuttles, drive ids and encoder ticks out of the domain; a person-operated truck is a capability string, nothing more.\n  FIX: speak in access:, hu:, equip: capabilities; the automation vocabulary stays behind the material-flow adapter.", strings.Join(bad, "\n  "))
	}
}

func TestWCSDetector(t *testing.T) {
	for _, s := range []string{"a divert code", "Chute 4", "the shuttle", "encoder ticks", "drive unit", "DRIVES"} {
		if len(wcsViolations(s, "x")) != 1 {
			t.Errorf("%q must be flagged", s)
		}
	}
	for _, s := range []string{"derived needs", "a driven rule", "diversion", "reach truck", "hu:pallet"} {
		if got := wcsViolations(s, "x"); len(got) != 0 {
			t.Errorf("%q must not be flagged, got %v", s, got)
		}
	}
}

// importsOf returns the import paths of one Go file.
func importsOf(t *testing.T, path string) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	var out []string
	for _, imp := range f.Imports {
		if p, err := strconv.Unquote(imp.Path.Value); err == nil {
			out = append(out, p)
		}
	}
	return out
}

const materialFlowImport = "/internal/adapters/outbound/materialflow"

// TestNothingButCmdImportsTheMaterialFlowAdapter: the door to the automation is used by the composition
// root only. A new adapter (the layout or equipment copies) importing it would put automation vocabulary
// next to person-operated equipment.
func TestNothingButCmdImportsTheMaterialFlowAdapter(t *testing.T) {
	var bad []string
	for _, path := range goFilesUnder(t, "..", true) {
		slash := filepath.ToSlash(path)
		if strings.Contains(slash, "/adapters/outbound/materialflow/") || strings.HasPrefix(slash, "../adapters/outbound/materialflow/") {
			continue
		}
		for _, imp := range importsOf(t, path) {
			if strings.HasSuffix(imp, materialFlowImport) {
				bad = append(bad, path)
			}
		}
	}
	if len(bad) > 0 {
		t.Fatalf("ARCHITECTURE VIOLATION: %v import the material-flow adapter\n  WHY: ADR 0015/0067 make it the only door to automation and only cmd/ wires it.\n  FIX: depend on a port in internal/application/ports.", bad)
	}
}

// portMethods returns the method names of the named interface in a Go source and the identifiers of every
// type used in its signatures.
func portMethods(t *testing.T, path, iface string) (methods, typeNames []string) {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	ast.Inspect(f, func(n ast.Node) bool {
		ts, ok := n.(*ast.TypeSpec)
		if !ok || ts.Name.Name != iface {
			return true
		}
		it, ok := ts.Type.(*ast.InterfaceType)
		if !ok {
			t.Fatalf("%s is not an interface", iface)
		}
		for _, m := range it.Methods.List {
			for _, name := range m.Names {
				methods = append(methods, name.Name)
			}
			ast.Inspect(m, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.Ident:
					typeNames = append(typeNames, x.Name)
				case *ast.SelectorExpr:
					typeNames = append(typeNames, x.Sel.Name)
				}
				return true
			})
		}
		return false
	})
	return methods, typeNames
}

// TestEquipmentCommandPortIsUnchanged: manual equipment reaches the claim through capability strings, so
// the automation port keeps its two transport methods and no capability type crosses it.
func TestEquipmentCommandPortIsUnchanged(t *testing.T) {
	methods, types := portMethods(t, filepath.Join("..", "application", "ports", "equipment.go"), "EquipmentCommandPort")
	slices.Sort(methods)
	if !slices.Equal(methods, []string{"CancelTransport", "RequestTransport"}) {
		t.Fatalf("EquipmentCommandPort methods = %v; ADR 0072 adds none (grants have their own port)", methods)
	}
	for _, name := range types {
		if strings.Contains(name, "Capabilit") || strings.Contains(name, "Grant") {
			t.Fatalf("EquipmentCommandPort mentions %q: capabilities and grants do not cross the automation door", name)
		}
	}
}
