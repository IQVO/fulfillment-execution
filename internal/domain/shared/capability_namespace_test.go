package shared_test

import (
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

func TestCapabilityIsEquipmentNeed(t *testing.T) {
	tests := []struct {
		c    shared.Capability
		want bool
	}{
		{"access:LIFT_HIGH", true},
		{"hu:pallet", true},
		{"equip:reach-truck", true},
		{"access:", false}, // a namespace with no value is not a need
		{"hu:", false},
		{"equip:", false},
		{"pick", false},
		{"reach-truck", false},
		{"", false},
		{"Access:LIFT_HIGH", false}, // the prefixes are exact
		{"xaccess:LIFT_HIGH", false},
		{"hazmat:access:x", false},
	}
	for _, tt := range tests {
		if got := tt.c.IsEquipmentNeed(); got != tt.want {
			t.Errorf("Capability(%q).IsEquipmentNeed() = %v, want %v", tt.c, got, tt.want)
		}
	}
}

func TestEquipmentNeedConstructors(t *testing.T) {
	if got := shared.AccessNeed("LIFT_HIGH"); got != "access:LIFT_HIGH" {
		t.Errorf("AccessNeed = %q", got)
	}
	if got := shared.HandlingNeed("pallet"); got != "hu:pallet" {
		t.Errorf("HandlingNeed = %q", got)
	}
	if got := shared.EquipNeed("reach-truck"); got != "equip:reach-truck" {
		t.Errorf("EquipNeed = %q", got)
	}
}
