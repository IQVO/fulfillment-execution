package shared_test

import (
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

var sharedPropCaps = []shared.Capability{"pick", "pack", "hazmat", "slam", ""}

func capSliceGen() *rapid.Generator[[]shared.Capability] {
	return rapid.SliceOfN(rapid.SampledFrom(sharedPropCaps), 0, 6)
}

// capIn is a linear scan of a raw capability slice.
func capIn(c shared.Capability, s []shared.Capability) bool {
	for _, x := range s {
		if x == c {
			return true
		}
	}
	return false
}

// TestCapabilitySetHasAllIsSubsetProp: HasAll is exactly "every required capability is held"
// (checked by a linear scan of the raw slices, duplicates included); every set holds the empty
// set and itself, holding is transitive, and Contains agrees with the slice.
func TestCapabilitySetHasAllIsSubsetProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		held, required, third := capSliceGen().Draw(t, "held"), capSliceGen().Draw(t, "required"), capSliceGen().Draw(t, "third")
		want := true
		for _, r := range required {
			want = want && capIn(r, held)
		}
		h, r, x := shared.NewCapabilitySet(held...), shared.NewCapabilitySet(required...), shared.NewCapabilitySet(third...)
		if got := h.HasAll(r); got != want {
			t.Fatalf("%v.HasAll(%v) = %v, want %v", held, required, got, want)
		}
		if !h.HasAll(shared.NewCapabilitySet()) || !h.HasAll(h) {
			t.Fatalf("%v does not hold the empty set or itself", held)
		}
		if h.HasAll(r) && r.HasAll(x) && !h.HasAll(x) {
			t.Fatalf("HasAll is not transitive over %v ⊇ %v ⊇ %v", held, required, third)
		}
		for _, c := range sharedPropCaps {
			if h.Contains(c) != capIn(c, held) {
				t.Fatalf("%v.Contains(%q) = %v", held, c, h.Contains(c))
			}
		}
	})
}

// TestCPTOrderProp: CPT keeps its instant and orders exactly like the instants it wraps
// (irreflexive, asymmetric).
func TestCPTOrderProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		base := time.Unix(rapid.Int64Range(0, 2_000_000_000).Draw(t, "base"), 0).UTC()
		a := base.Add(time.Duration(rapid.Int64Range(-2, 2).Draw(t, "aNs")))
		b := base.Add(time.Duration(rapid.Int64Range(-2, 2).Draw(t, "bNs")))
		ca, cb := shared.NewCPT(a), shared.NewCPT(b)
		if !ca.Time().Equal(a) || ca.Before(cb) != a.Before(b) || ca.Before(ca) || (ca.Before(cb) && cb.Before(ca)) {
			t.Fatalf("CPT order of %v and %v: Before=%v/%v", a, b, ca.Before(cb), cb.Before(ca))
		}
	})
}

// FuzzSiteOfLocationCode: any string either is refused with ("", false) or has exactly seven
// non-empty "-"-separated segments and yields the first as its site; rebuilding a code from that
// site and six other segments gives the same site back.
func FuzzSiteOfLocationCode(f *testing.F) {
	for _, s := range []string{"WH1-FWD-AMB-A01-01-01-A", "S-1-2-3-4-5-6", "", "-------", "WH1-FWD--A01-01-01-A", "a-b-c-d-e-f-g-h"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, code string) {
		site, ok := shared.SiteOfLocationCode(code)
		parts := strings.Split(code, "-")
		wellFormed := len(parts) == 7
		for _, p := range parts {
			wellFormed = wellFormed && p != ""
		}
		if ok != wellFormed || (ok && site != parts[0]) || (!ok && site != "") {
			t.Fatalf("SiteOfLocationCode(%q) = %q, %v; segments %q", code, site, ok, parts)
		}
		if ok {
			again, ok2 := shared.SiteOfLocationCode(site + "-Z-Z-Z-Z-Z-Z")
			if !ok2 || again != site {
				t.Fatalf("rebuilt code for site %q gives %q, %v", site, again, ok2)
			}
		}
	})
}
