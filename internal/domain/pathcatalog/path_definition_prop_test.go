package pathcatalog_test

import (
	"errors"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/pathcatalog"
)

// naiveLookup is a reference oracle built differently from Lookup: it cuts the lower-cased id at
// every "-" (and keeps the whole id) and returns the declaration whose lower-cased prefix equals
// the longest such cut, the first declared one on a tie. ok=false means no path recognises id.
func naiveLookup(defs []pathcatalog.PathDefinition, id string) (pathcatalog.PathDefinition, bool) {
	lower := strings.ToLower(id)
	cuts := []string{lower}
	for i := len(lower) - 1; i >= 0; i-- {
		if lower[i] == '-' {
			cuts = append(cuts, lower[:i])
		}
	}
	for _, cut := range cuts { // longest first
		for _, d := range defs {
			if d.MatchPrefix != "" && strings.ToLower(d.MatchPrefix) == cut {
				return d, true
			}
		}
	}
	return pathcatalog.PathDefinition{}, false
}

func pathDefGen() *rapid.Generator[pathcatalog.PathDefinition] {
	return rapid.Custom(func(t *rapid.T) pathcatalog.PathDefinition {
		return pathcatalog.PathDefinition{
			Id:          rapid.StringMatching(`[A-Z]{1,6}`).Draw(t, "id"),
			MatchPrefix: rapid.SampledFrom([]string{"", "pick", "PICK", "pick-zone", "pack", "pick-", "slam", "Rebin"}).Draw(t, "prefix"),
			Direct:      rapid.Bool().Draw(t, "direct"),
		}
	})
}

// TestLookupMatchesNaiveOracleProp: for any catalogue and any path id built from the declared
// prefixes plus suffixes, separators and case changes, Lookup agrees with the naive oracle:
// the same definition, or ErrUnknownPath with the zero value when nothing matches.
func TestLookupMatchesNaiveOracleProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		defs := rapid.SliceOfN(pathDefGen(), 0, 6).Draw(t, "defs")
		id := rapid.SampledFrom([]string{"pick", "PICK-zone-a", "pick-zone", "pick-zone-", "picking", "pick--x", "pack-1", "", "-", "rebin-T5", "slamx", "pick-"}).Draw(t, "base") +
			rapid.SampledFrom([]string{"", "-a", "-ZONE-b", "x"}).Draw(t, "suffix")
		cat := pathcatalog.New(defs)
		got, err := cat.Lookup(id)
		want, ok := naiveLookup(defs, id)
		if !ok {
			if !errors.Is(err, pathcatalog.ErrUnknownPath) || got.Id != "" || got.MatchPrefix != "" {
				t.Fatalf("Lookup(%q) over %+v = %+v, %v; want ErrUnknownPath", id, defs, got, err)
			}
			return
		}
		if err != nil || got.Id != want.Id || got.MatchPrefix != want.MatchPrefix || got.Direct != want.Direct {
			t.Fatalf("Lookup(%q) over %+v = %+v, %v; want %+v", id, defs, got, err, want)
		}
	})
}

// TestCatalogueIdsAndIsolationProp: Ids lists every declared id in declaration order, and the
// catalogue keeps its own copy, so a caller editing its slice afterwards changes nothing.
func TestCatalogueIdsAndIsolationProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		defs := rapid.SliceOfN(pathDefGen(), 0, 6).Draw(t, "defs")
		cat := pathcatalog.New(defs)
		before := cat.Ids()
		for i := range defs {
			defs[i].Id, defs[i].MatchPrefix = "MUTATED", "mutated"
		}
		ids := cat.Ids()
		if len(ids) != len(before) {
			t.Fatalf("Ids = %v, want %d ids", ids, len(before))
		}
		for i := range ids {
			if ids[i] != before[i] || ids[i] == "MUTATED" {
				t.Fatalf("Ids = %v after the caller edited its slice, want %v", ids, before)
			}
		}
		if _, err := cat.Lookup("mutated"); !errors.Is(err, pathcatalog.ErrUnknownPath) {
			t.Fatalf("an edit of the caller's slice leaked into the catalogue: %v", err)
		}
	})
}
