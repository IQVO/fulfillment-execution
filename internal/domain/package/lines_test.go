package pack_test

import (
	"reflect"
	"testing"

	pack "github.com/claudioed/fulfillment-execution/internal/domain/package"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

func TestPackage_Lines(t *testing.T) {
	ownCase := func(units int) *pack.OwnContainer {
		return &pack.OwnContainer{Source: pack.ContainerSourceCase, UnitsPerPack: units}
	}
	tests := []struct {
		name      string
		contents  []string
		container *pack.OwnContainer
		want      []shared.PackageLine
	}{
		{name: "carton counts scans per SKU in first-scan order", contents: []string{"b", "a", "b", "b"},
			want: []shared.PackageLine{{SKU: "b", Quantity: 3}, {SKU: "a", Quantity: 1}}},
		{name: "no scan list", contents: nil},
		{name: "an entry naming no SKU", contents: []string{"a", ""}},
		{name: "own case holds its units per pack", contents: []string{"a"}, container: ownCase(12),
			want: []shared.PackageLine{{SKU: "a", Quantity: 12}}},
		{name: "own case of one unit", contents: []string{"a"}, container: ownCase(1),
			want: []shared.PackageLine{{SKU: "a", Quantity: 1}}},
		{name: "own case without units per pack", contents: []string{"a"}, container: ownCase(0)},
		{name: "own case with no scan list", contents: nil, container: ownCase(12)},
		{name: "own case with two entries", contents: []string{"a", "b"}, container: ownCase(12)},
		{name: "own case naming no SKU", contents: []string{""}, container: ownCase(12)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := pack.Rehydrate("pkg-1", "order-1", "task-1", pack.Sealed, tt.contents, false, nil, false).
				RestoreOwnContainer(tt.container)
			if got := p.Lines(); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("Lines() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestNewOwnContainerFromCase_KeepsUnitsPerPack(t *testing.T) {
	oc, err := pack.NewOwnContainerFromCase(12, pack.CaseLevel{
		UnitsPerPack: 12, Dims: &pack.Dimensions{LengthMM: 1, WidthMM: 1, HeightMM: 1, WeightG: 1},
	})
	if err != nil {
		t.Fatalf("NewOwnContainerFromCase: %v", err)
	}
	if oc.UnitsPerPack != 12 {
		t.Fatalf("UnitsPerPack = %d, want 12", oc.UnitsPerPack)
	}
}
