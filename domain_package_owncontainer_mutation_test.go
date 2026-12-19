package main_test

// Mutation-anchor tests for internal/domain/package/own_container.go.
//
// They live in the module root for the reason domain_package_mutation_test.go explains: gremlins
// v0.6.0 runs the module ROOT package's tests for every mutant of internal/domain/package (the
// directory is `package`, the declared name `pack`), so the package's own unit and model tests
// (own_container_test.go, package_model_prop_test.go) never run against those mutants. Each case
// pins one boundary or one polarity of a condition in Dimensions.Valid, CaseLevel.activeAt,
// ResolveActiveCase, NewOwnContainerFromCase and Package.WithOwnContainer.

import (
	"errors"
	"testing"
	"time"

	pack "github.com/claudioed/fulfillment-execution/internal/domain/package"
)

var mutOCAt = time.Date(2026, 10, 24, 12, 0, 0, 0, time.UTC)

func TestMutAnchor_Dimensions_EveryMeasureMustBePositive(t *testing.T) {
	ok := pack.Dimensions{LengthMM: 1, WidthMM: 1, HeightMM: 1, WeightG: 1}
	if !ok.Valid() {
		t.Fatalf("%+v (all 1) must be valid", ok)
	}
	for name, set := range map[string]func(*pack.Dimensions, int){
		"length": func(d *pack.Dimensions, v int) { d.LengthMM = v },
		"width":  func(d *pack.Dimensions, v int) { d.WidthMM = v },
		"height": func(d *pack.Dimensions, v int) { d.HeightMM = v },
		"weight": func(d *pack.Dimensions, v int) { d.WeightG = v },
	} {
		for _, v := range []int{0, -1} {
			d := ok
			set(&d, v)
			if d.Valid() {
				t.Fatalf("%s = %d must make %+v invalid", name, v, d)
			}
		}
	}
}

func mutCase(version int64, from time.Time, to *time.Time, gtin string) pack.CaseLevel {
	return pack.CaseLevel{GTIN: gtin, UnitsPerPack: 6, Dims: &pack.Dimensions{LengthMM: 4, WidthMM: 3, HeightMM: 2, WeightG: 900}, Version: version, EffectiveFrom: from, EffectiveTo: to}
}

func TestMutAnchor_ResolveActiveCase_Window(t *testing.T) {
	end := mutOCAt.Add(time.Hour)
	ended := mutOCAt
	cases := []struct {
		name    string
		levels  []pack.CaseLevel
		gtin    string
		wantErr error
	}{
		{"starts exactly now (inclusive)", []pack.CaseLevel{mutCase(1, mutOCAt, nil, "A")}, "A", nil},
		{"open-ended, started before", []pack.CaseLevel{mutCase(1, mutOCAt.Add(-time.Hour), nil, "A")}, "A", nil},
		{"ends later", []pack.CaseLevel{mutCase(1, mutOCAt.Add(-time.Hour), &end, "A")}, "A", nil},
		{"ends exactly now (exclusive)", []pack.CaseLevel{mutCase(1, mutOCAt.Add(-time.Hour), &ended, "A")}, "", pack.ErrCaseLevelRetired},
		{"starts later", []pack.CaseLevel{mutCase(1, mutOCAt.Add(time.Second), nil, "A")}, "", pack.ErrNoCaseLevel},
		{"none known", nil, "", pack.ErrNoCaseLevel},
		{"higher version wins", []pack.CaseLevel{mutCase(1, mutOCAt, nil, "A"), mutCase(2, mutOCAt, nil, "B")}, "B", nil},
		{"higher version wins, listed first", []pack.CaseLevel{mutCase(2, mutOCAt, nil, "B"), mutCase(1, mutOCAt, nil, "A")}, "B", nil},
		{"equal versions: the first listed stays", []pack.CaseLevel{mutCase(3, mutOCAt, nil, "A"), mutCase(3, mutOCAt, nil, "B")}, "A", nil},
		{"an active level beats a retired one", []pack.CaseLevel{mutCase(9, mutOCAt.Add(-time.Hour), &ended, "OLD"), mutCase(1, mutOCAt, nil, "A")}, "A", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := pack.ResolveActiveCase(tc.levels, mutOCAt)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) || got.GTIN != "" {
					t.Fatalf("got %+v, %v; want %v", got, err, tc.wantErr)
				}
				return
			}
			if err != nil || got.GTIN != tc.gtin {
				t.Fatalf("got %+v, %v; want GTIN %s", got, err, tc.gtin)
			}
		})
	}
}

func TestMutAnchor_NewOwnContainerFromCase(t *testing.T) {
	c := mutCase(1, mutOCAt, nil, "10012345678902")
	oc, err := pack.NewOwnContainerFromCase(6, c)
	if err != nil || oc.GTIN != c.GTIN || oc.Source != pack.ContainerSourceCase || oc.Dims != *c.Dims {
		t.Fatalf("one full case: %+v, %v", oc, err)
	}
	for _, q := range []int{5, 7} {
		if _, err := pack.NewOwnContainerFromCase(q, c); !errors.Is(err, pack.ErrOwnContainerQuantityMismatch) {
			t.Fatalf("quantity %d: %v, want ErrOwnContainerQuantityMismatch", q, err)
		}
	}
	noDims := c
	noDims.Dims = nil
	if _, err := pack.NewOwnContainerFromCase(6, noDims); !errors.Is(err, pack.ErrCaseDimensionsUnknown) {
		t.Fatalf("nil dims: %v, want ErrCaseDimensionsUnknown", err)
	}
	zero := c
	zero.Dims = &pack.Dimensions{LengthMM: 4, WidthMM: 3, HeightMM: 0, WeightG: 900}
	if _, err := pack.NewOwnContainerFromCase(6, zero); !errors.Is(err, pack.ErrCaseDimensionsUnknown) {
		t.Fatalf("zero height: %v, want ErrCaseDimensionsUnknown", err)
	}
}

func TestMutAnchor_WithOwnContainer_OnlyWhileOpen(t *testing.T) {
	oc := pack.OwnContainer{Source: pack.ContainerSourceCase, GTIN: "g", Dims: pack.Dimensions{LengthMM: 1, WidthMM: 1, HeightMM: 1, WeightG: 1}}
	p := newMutPackage(false)
	if err := p.WithOwnContainer(oc); err != nil || p.OwnContainer() == nil || *p.OwnContainer() != oc {
		t.Fatalf("open package: %v, %+v", err, p.OwnContainer())
	}
	for _, st := range []pack.Status{pack.Sealed, pack.Labeled, pack.Diverted} {
		q := pack.Rehydrate("p", "o", "t", st, []string{"sku-1"}, false, nil, false)
		if err := q.WithOwnContainer(oc); !errors.Is(err, pack.ErrAlreadySealed) || q.OwnContainer() != nil {
			t.Fatalf("%s package: %v, %+v; want ErrAlreadySealed and no container", st, err, q.OwnContainer())
		}
	}
}
