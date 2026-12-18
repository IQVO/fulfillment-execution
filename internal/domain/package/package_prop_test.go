package pack_test

import (
	"errors"
	"testing"

	"pgregory.net/rapid"

	pack "github.com/claudioed/fulfillment-execution/internal/domain/package"
)

// TestSegregationMatrixSymmetricProp: incompatibility between two DOT hazard classes does not
// depend on which one was scanned first, and anything outside 1..9 (no class, unknown class)
// is never incompatible with anything.
func TestSegregationMatrixSymmetricProp(t *testing.T) {
	if err := pack.ValidateSegregationMatrix(); err != nil {
		t.Fatal(err)
	}
	rapid.Check(t, func(t *rapid.T) {
		a, b := rapid.IntRange(-3, 12).Draw(t, "a"), rapid.IntRange(-3, 12).Draw(t, "b")
		if pack.IsSegregationIncompatible(a, b) != pack.IsSegregationIncompatible(b, a) {
			t.Fatalf("incompatibility of %d and %d is not symmetric", a, b)
		}
		if (a < 1 || a > 9 || b < 1 || b > 9) && pack.IsSegregationIncompatible(a, b) {
			t.Fatalf("%d and %d are flagged incompatible but one is not a DOT class", a, b)
		}
	})
}

// packageModel is the oracle of a Package's scan -> seal -> weigh lifecycle.
type packageModel struct {
	p       *pack.Package
	status  pack.Status
	skus    []string
	classes []int
}

func (m *packageModel) scan(t *rapid.T) {
	sku := rapid.StringMatching(`[A-Z]{1,3}-[0-9]{1,3}`).Draw(t, "sku")
	class := rapid.IntRange(0, 9).Draw(t, "class")
	err := m.p.ScanItemWithClass(sku, class)
	conflict := false
	for _, c := range m.classes {
		conflict = conflict || (class != 0 && pack.IsSegregationIncompatible(class, c))
	}
	switch {
	case m.status != pack.Open:
		if !errors.Is(err, pack.ErrAlreadySealed) {
			t.Fatalf("scan on %s: got %v, want ErrAlreadySealed", m.status, err)
		}
	case conflict:
		if !errors.Is(err, pack.ErrPackageSegregationViolation) {
			t.Fatalf("scan of class %d among %v: got %v, want ErrPackageSegregationViolation", class, m.classes, err)
		}
	default:
		if err != nil {
			t.Fatalf("scan of class %d among %v: %v", class, m.classes, err)
		}
		m.skus = append(m.skus, sku)
		if class != 0 {
			m.classes = append(m.classes, class)
		}
	}
}

func (m *packageModel) seal(t *rapid.T) {
	err := m.p.Seal()
	switch {
	case m.status != pack.Open:
		if !errors.Is(err, pack.ErrAlreadySealed) {
			t.Fatalf("seal on %s: got %v, want ErrAlreadySealed", m.status, err)
		}
	case len(m.skus) == 0:
		if !errors.Is(err, pack.ErrNoScannedContents) {
			t.Fatalf("seal of an empty package: got %v, want ErrNoScannedContents", err)
		}
	default:
		if err != nil {
			t.Fatalf("seal: %v", err)
		}
		m.status = pack.Sealed
	}
}

func (m *packageModel) weigh(t *rapid.T) {
	expected := float64(rapid.IntRange(0, 5000).Draw(t, "expectedGrams")) / 1000
	actual := float64(rapid.IntRange(0, 5000).Draw(t, "actualGrams")) / 1000
	labelled, err := m.p.Weigh(expected, actual)
	switch {
	case m.status == pack.Open:
		if !errors.Is(err, pack.ErrNotSealed) || labelled {
			t.Fatalf("weigh while open: got %v, %v", labelled, err)
		}
	case m.status != pack.Sealed:
		if !errors.Is(err, pack.ErrAlreadyProcessed) || labelled {
			t.Fatalf("weigh on %s: got %v, %v", m.status, labelled, err)
		}
	default:
		if err != nil {
			t.Fatalf("weigh: %v", err)
		}
		diff := expected - actual
		if diff < 0 {
			diff = -diff
		}
		within := diff <= pack.WeightTolerance
		if labelled != within {
			t.Fatalf("weigh(%v, %v) labelled=%v, but |diff|=%v vs tolerance %v", expected, actual, labelled, diff, pack.WeightTolerance)
		}
		m.status = pack.Diverted
		if within {
			m.status = pack.Labeled
		}
	}
}

func (m *packageModel) check(t *rapid.T) {
	if m.p.Status() != m.status {
		t.Fatalf("status %s, model %s", m.p.Status(), m.status)
	}
	if got := len(m.p.ScannedContents()); got != len(m.skus) {
		t.Fatalf("%d scanned items, model %d", got, len(m.skus))
	}
	if got := len(m.p.ScannedHazardClasses()); got != len(m.classes) {
		t.Fatalf("%d hazard classes, model %d", got, len(m.classes))
	}
	for i, a := range m.classes {
		for _, b := range m.classes[i+1:] {
			if pack.IsSegregationIncompatible(a, b) {
				t.Fatalf("package holds incompatible classes %d and %d", a, b)
			}
		}
	}
	wantLane := pack.SortLaneStandard
	if len(m.classes) > 0 {
		wantLane = pack.SortLaneHazmat
	}
	if m.p.SortLane() != wantLane {
		t.Fatalf("sort lane %s, want %s", m.p.SortLane(), wantLane)
	}
}

// TestPackageLifecycleProp drives a package through random ScanItemWithClass / Seal / Weigh calls:
// items are accepted only while OPEN and never when their hazard class is incompatible with one
// already inside, an empty package cannot be sealed, a weigh is allowed once, from SEALED, and
// labels exactly when the deviation is within the tolerance.
func TestPackageLifecycleProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		m := &packageModel{p: pack.New("p-1", "order-1", "t-1", false, false), status: pack.Open}
		t.Repeat(map[string]func(*rapid.T){"scan": m.scan, "seal": m.seal, "weigh": m.weigh, "": m.check})
	})
}

// FuzzParseStatus: only the four canonical statuses are accepted and returned unchanged.
func FuzzParseStatus(f *testing.F) {
	for _, s := range []string{"", "OPEN", "open", "SEALED", "LABELED", "DIVERTED", " OPEN"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		st, err := pack.ParseStatus(s)
		ok := s == "OPEN" || s == "SEALED" || s == "LABELED" || s == "DIVERTED"
		if (err == nil) != ok || (err == nil && string(st) != s) || (err != nil && (st != "" || !errors.Is(err, pack.ErrUnknownStatus))) {
			t.Fatalf("ParseStatus(%q) = %q, %v", s, st, err)
		}
	})
}
