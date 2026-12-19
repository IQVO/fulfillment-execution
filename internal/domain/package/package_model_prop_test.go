package pack_test

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"pgregory.net/rapid"

	pack "github.com/claudioed/fulfillment-execution/internal/domain/package"
)

// pkgModelClasses are the hazard classes the generator draws. Among them (49 CFR 177.848, the
// table segregation.go encodes) class 1 conflicts with every class, itself included, 2 and 3
// conflict with each other, and 9 conflicts only with 1; 0 is unclassified. The model keeps
// these few pairs itself instead of calling the package's matrix.
var pkgModelClasses = []int{0, 0, 1, 2, 3, 9}

func pkgModelConflict(a, b int) bool {
	if a == 0 || b == 0 {
		return false
	}
	return a == 1 || b == 1 || (a == 2 && b == 3) || (a == 3 && b == 2)
}

// pkgModel is the oracle of one Package: scanned SKUs and hazard classes in order, the
// status, the packing hints and the own container, advanced by the documented rules alone.
type pkgModel struct {
	p        *pack.Package
	status   pack.Status
	skus     []string
	classes  []int
	fragile  bool
	giftWrap bool
	oc       *pack.OwnContainer
}

func (m *pkgModel) state() string { return string(m.status) }

func (m *pkgModel) expect(t *rapid.T, op string, got, want error) {
	switch {
	case want != nil && !errors.Is(got, want):
		t.Fatalf("%s on %s package: got %v, want %v", op, m.status, got, want)
	case want == nil && got != nil:
		t.Fatalf("%s on %s package: unexpected %v", op, m.status, got)
	}
}

func (m *pkgModel) predictScan(class int) error {
	if m.status != pack.Open {
		return pack.ErrAlreadySealed
	}
	for _, c := range m.classes {
		if pkgModelConflict(class, c) {
			return pack.ErrPackageSegregationViolation
		}
	}
	return nil
}

func (m *pkgModel) applyScan(t *rapid.T, sku string, class int, err error) {
	want := m.predictScan(class)
	m.expect(t, "scan", err, want)
	if want != nil {
		return
	}
	m.skus = append(m.skus, sku)
	if class != 0 {
		m.classes = append(m.classes, class)
	}
}

func (m *pkgModel) scanWithClass(t *rapid.T) {
	sku := rapid.SampledFrom([]string{"SKU-1", "SKU-2", ""}).Draw(t, "sku")
	class := rapid.SampledFrom(pkgModelClasses).Draw(t, "class")
	m.applyScan(t, sku, class, m.p.ScanItemWithClass(sku, class))
}

// scan is ScanItem: an item without a hazard class.
func (m *pkgModel) scan(t *rapid.T) {
	sku := rapid.SampledFrom([]string{"SKU-1", "SKU-3"}).Draw(t, "sku")
	m.applyScan(t, sku, 0, m.p.ScanItem(sku))
}

func (m *pkgModel) seal(t *rapid.T) {
	err := m.p.Seal()
	switch {
	case m.status != pack.Open:
		m.expect(t, "seal", err, pack.ErrAlreadySealed)
	case len(m.skus) == 0:
		m.expect(t, "seal", err, pack.ErrNoScannedContents)
	default:
		m.expect(t, "seal", err, nil)
		m.status = pack.Sealed
	}
}

// weigh draws whole grams, so the deviation is a clean number of grams (see Observation O-3 for
// the decimal boundary): labelled exactly when |expected - actual| is within the tolerance.
func (m *pkgModel) weigh(t *rapid.T) {
	expected := float64(rapid.IntRange(0, 3000).Draw(t, "expectedG")) / 1000
	actual := expected + float64(rapid.IntRange(-120, 120).Draw(t, "deltaG"))/1000
	labelled, err := m.p.Weigh(expected, actual)
	switch {
	case m.status == pack.Open:
		m.expect(t, "weigh", err, pack.ErrNotSealed)
	case m.status != pack.Sealed:
		m.expect(t, "weigh", err, pack.ErrAlreadyProcessed)
	default:
		m.expect(t, "weigh", err, nil)
		within := math.Abs(actual-expected) <= pack.WeightTolerance
		m.status = pack.Diverted
		if within {
			m.status = pack.Labeled
		}
		if labelled != within {
			t.Fatalf("Weigh(%v, %v) labelled=%v, want %v", expected, actual, labelled, within)
		}
		return
	}
	if labelled {
		t.Fatalf("a refused weigh applied the label")
	}
}

func (m *pkgModel) ownContainer(t *rapid.T) {
	oc := pack.OwnContainer{
		Source: pack.ContainerSourceCase, GTIN: rapid.SampledFrom([]string{"10012345678902", "10098765432109"}).Draw(t, "gtin"),
		Dims: pack.Dimensions{LengthMM: 400, WidthMM: 300, HeightMM: rapid.IntRange(1, 500).Draw(t, "heightMM"), WeightG: 5000},
	}
	err := m.p.WithOwnContainer(oc)
	if m.status != pack.Open {
		m.expect(t, "with-own-container", err, pack.ErrAlreadySealed)
		return
	}
	m.expect(t, "with-own-container", err, nil)
	m.oc = &oc
}

// pkgView is everything a package exposes, compared as one value.
type pkgView struct {
	Status   pack.Status
	Skus     []string
	Classes  []int
	Lane     string
	Fragile  bool
	GiftWrap bool
	OC       *pack.OwnContainer
	Id       string
	Order    string
	Task     string
}

func pkgViewOf(p *pack.Package) pkgView {
	return pkgView{Status: p.Status(), Skus: append([]string(nil), p.ScannedContents()...), Classes: append([]int(nil), p.ScannedHazardClasses()...),
		Lane: p.SortLane(), Fragile: p.FragileHandling(), GiftWrap: p.GiftWrapRequested(), OC: p.OwnContainer(),
		Id: string(p.Id()), Order: string(p.OrderRef()), Task: string(p.TaskId())}
}

func (m *pkgModel) want() pkgView {
	lane := pack.SortLaneStandard
	switch {
	case len(m.classes) > 0:
		lane = pack.SortLaneHazmat
	case m.fragile:
		lane = pack.SortLaneFragileNoTilt
	}
	return pkgView{Status: m.status, Skus: append([]string(nil), m.skus...), Classes: append([]int(nil), m.classes...), Lane: lane,
		Fragile: m.fragile, GiftWrap: m.giftWrap, OC: m.oc, Id: "p-1", Order: "order-1", Task: "t-1"}
}

// check: the getters agree with the model, a package never holds two conflicting classes, and
// Rehydrate + RestoreOwnContainer of the getters is the same package.
func (m *pkgModel) check(t *rapid.T) {
	got := pkgViewOf(m.p)
	if !reflect.DeepEqual(got, m.want()) {
		t.Fatalf("package\n got %+v\nwant %+v", got, m.want())
	}
	for i, a := range got.Classes {
		for _, b := range got.Classes[i+1:] {
			if pkgModelConflict(a, b) {
				t.Fatalf("package holds conflicting classes %d and %d", a, b)
			}
		}
	}
	p := m.p
	back := pack.Rehydrate(p.Id(), p.OrderRef(), p.TaskId(), p.Status(), append([]string(nil), p.ScannedContents()...), p.FragileHandling(),
		append([]int(nil), p.ScannedHazardClasses()...), p.GiftWrapRequested()).RestoreOwnContainer(p.OwnContainer())
	if !reflect.DeepEqual(pkgViewOf(back), got) {
		t.Fatalf("Rehydrate(getters) = %+v, want %+v", pkgViewOf(back), got)
	}
}

func runPackageModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		fragile, gift := rapid.Bool().Draw(t, "fragile"), rapid.Bool().Draw(t, "giftWrap")
		m := &pkgModel{p: pack.New("p-1", "order-1", "t-1", fragile, gift), status: pack.Open, fragile: fragile, giftWrap: gift}
		cov.repeat(t, map[string]func(*rapid.T){
			"scanWithClass": m.scanWithClass, "scan": m.scan, "seal": m.seal, "weigh": m.weigh, "ownContainer": m.ownContainer,
		}, m.check, m.state)
	})
}

// TestPackageModelProp drives one package through random ScanItemWithClass / ScanItem / Seal /
// Weigh / WithOwnContainer calls: items and an own container are accepted only while OPEN, an
// item whose hazard class conflicts with one already inside is refused, an empty package cannot
// be sealed, a weigh is allowed once and only from SEALED, every refused call changes nothing,
// the sort lane follows hazmat > fragile > standard, and the persisted shape round-trips.
func TestPackageModelProp(t *testing.T) { runPackageModel(t, nil) }

// TestPackageModelPropCoverage: every action runs and every status is reached.
func TestPackageModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runPackageModel(t, cov)
	cov.require(t, string(pack.Open), string(pack.Sealed), string(pack.Labeled), string(pack.Diverted))
}

// TestWeighDecimalBoundaryIsFloatSensitive pins Observation O-3 (PBT.md): a deviation of exactly
// WeightTolerance written in decimal kilograms is not always "within" it, because the weights are
// float64. 1.00 vs 1.05 differs by 0.05000000000000004 and is diverted; 0.10 vs 0.15 is labelled.
func TestWeighDecimalBoundaryIsFloatSensitive(t *testing.T) {
	for _, tc := range []struct {
		expected, actual float64
		label            bool
	}{{1.00, 1.05, false}, {0.10, 0.15, true}} {
		p := pack.New("p-1", "order-1", "t-1", false, false)
		if err := p.ScanItem("SKU-1"); err != nil {
			t.Fatal(err)
		}
		if err := p.Seal(); err != nil {
			t.Fatal(err)
		}
		got, err := p.Weigh(tc.expected, tc.actual)
		if err != nil || got != tc.label {
			t.Fatalf("Weigh(%v, %v) = %v, %v; pinned %v", tc.expected, tc.actual, got, err, tc.label)
		}
	}
}
