package shared_test

import (
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

func TestAisleAndLevelOfLocationCode(t *testing.T) {
	tests := []struct {
		code      string
		wantAisle string
		wantLevel string
		wantOK    bool
	}{
		{"WH1-STOR-AMB-A07-03-02-B", "WH1-STOR-AMB-A07", "02", true},
		{"S-1-2-3-4-5-6", "S-1-2-3", "5", true},
		{"", "", "", false},
		{"WH1", "", "", false},
		{"WH1-FWD-AMB-A01-01-01", "", "", false},
		{"WH1-FWD-AMB-A01-01-01-A-X", "", "", false},
		{"-FWD-AMB-A01-01-01-A", "", "", false},
		{"WH1-FWD-AMB-A01-01--A", "", "", false},
		{"WH1-FWD-AMB--01-01-A", "", "", false},
		{"WH1-FWD-AMB-A01-01-01-", "", "", false},
	}
	for _, tt := range tests {
		aisle, aok := shared.AisleOfLocationCode(tt.code)
		level, lok := shared.LevelOfLocationCode(tt.code)
		if aisle != tt.wantAisle || aok != tt.wantOK {
			t.Errorf("AisleOfLocationCode(%q) = (%q, %v), want (%q, %v)", tt.code, aisle, aok, tt.wantAisle, tt.wantOK)
		}
		if level != tt.wantLevel || lok != tt.wantOK {
			t.Errorf("LevelOfLocationCode(%q) = (%q, %v), want (%q, %v)", tt.code, level, lok, tt.wantLevel, tt.wantOK)
		}
	}
}

// TestPropLocationCodePartsMatchFacilityLayoutShape: for every well-formed seven-segment code the aisle is
// the first four segments joined (facility-layout's aisle id, zone id + aisle code) and the level is
// the sixth; the three accessors agree on which codes are well-formed.
func TestPropLocationCodePartsMatchFacilityLayoutShape(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		seg := rapid.StringMatching(`[A-Z0-9]{1,6}`)
		parts := make([]string, 7)
		for i := range parts {
			parts[i] = seg.Draw(t, "segment")
		}
		code := strings.Join(parts, "-")
		aisle, aok := shared.AisleOfLocationCode(code)
		level, lok := shared.LevelOfLocationCode(code)
		site, sok := shared.SiteOfLocationCode(code)
		if !aok || !lok || !sok {
			t.Fatalf("%q must be well-formed for all three accessors", code)
		}
		if aisle != strings.Join(parts[:4], "-") || level != parts[5] || site != parts[0] {
			t.Fatalf("%q: aisle=%q level=%q site=%q", code, aisle, level, site)
		}
		if !strings.HasPrefix(aisle, site+"-") {
			t.Fatalf("aisle %q must start with its site %q", aisle, site)
		}
	})
}

// TestPropLocationCodePartsRejectWrongSegmentCount: any other segment count has no aisle and no level.
func TestPropLocationCodePartsRejectWrongSegmentCount(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 12).Draw(t, "segments")
		if n == 7 {
			return
		}
		parts := make([]string, n)
		for i := range parts {
			parts[i] = rapid.StringMatching(`[A-Z0-9]{1,4}`).Draw(t, "segment")
		}
		code := strings.Join(parts, "-")
		if a, ok := shared.AisleOfLocationCode(code); ok || a != "" {
			t.Fatalf("AisleOfLocationCode(%q) = (%q, %v)", code, a, ok)
		}
		if l, ok := shared.LevelOfLocationCode(code); ok || l != "" {
			t.Fatalf("LevelOfLocationCode(%q) = (%q, %v)", code, l, ok)
		}
	})
}
