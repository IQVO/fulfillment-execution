package kafka

import "github.com/claudioed/fulfillment-execution/internal/domain/shared"

// PackageLineData is one entry of PackageManifested's lines (ADR 0077).
type PackageLineData struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}

// PackageContainerData is PackageManifested's own container (ADR 0077):
// millimetres and grams of the case the package ships in.
type PackageContainerData struct {
	Source   string `json:"source"`
	GTIN     string `json:"gtin"`
	LengthMM int    `json:"length_mm"`
	WidthMM  int    `json:"width_mm"`
	HeightMM int    `json:"height_mm"`
	WeightG  int    `json:"weight_g"`
}

// manifestLines is nil for no lines, so the member is omitted.
func manifestLines(lines []shared.PackageLine) []PackageLineData {
	var out []PackageLineData
	for _, l := range lines {
		out = append(out, PackageLineData{SKU: l.SKU, Quantity: l.Quantity})
	}
	return out
}

// manifestContainer is nil for an ordinary carton, so the member is omitted.
func manifestContainer(c *shared.OwnContainerFact) *PackageContainerData {
	if c == nil {
		return nil
	}
	return &PackageContainerData{
		Source: c.Source, GTIN: c.GTIN,
		LengthMM: c.LengthMM, WidthMM: c.WidthMM, HeightMM: c.HeightMM, WeightG: c.WeightG,
	}
}
