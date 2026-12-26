package pack

import "github.com/claudioed/fulfillment-execution/internal/domain/shared"

// Lines is what the package holds, per SKU in first-scan order (ADR 0077),
// or nil when it is not known. An own-container package holds its case's
// UnitsPerPack of its one SKU; a carton holds one unit per scan entry.
func (p *Package) Lines() []shared.PackageLine {
	if p.ownContainer != nil {
		return p.caseLines()
	}
	var lines []shared.PackageLine
	index := make(map[string]int, len(p.scannedContents))
	for _, sku := range p.scannedContents {
		if sku == "" {
			// An entry that names no SKU makes the whole list unreliable.
			return nil
		}
		i, seen := index[sku]
		if !seen {
			i = len(lines)
			index[sku] = i
			lines = append(lines, shared.PackageLine{SKU: sku})
		}
		lines[i].Quantity++
	}
	return lines
}

// caseLines is Lines for an own-container package: its scan list names the
// SKU once, so without the case's units per pack the quantity is unknown.
func (p *Package) caseLines() []shared.PackageLine {
	units := p.ownContainer.UnitsPerPack
	if units <= 0 || len(p.scannedContents) != 1 || p.scannedContents[0] == "" {
		return nil
	}
	return []shared.PackageLine{{SKU: p.scannedContents[0], Quantity: units}}
}
