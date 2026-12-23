package shared

import "strings"

// The three namespaces of the capabilities a task can need because of the
// equipment its work takes, next to the path capabilities ("pick", "pack",
// "hazmat"...) that process-path-management owns. The domain sees only these
// strings, never a unit id or a command (ADR 0015, ADR 0072).
const (
	// CapabilityAccessPrefix prefixes the access class an aisle level asks
	// for: access:STEP, access:LIFT_LOW, access:LIFT_HIGH, access:VNA.
	CapabilityAccessPrefix = "access:"
	// CapabilityHandlingPrefix prefixes the handling unit a slot takes:
	// hu:pallet.
	CapabilityHandlingPrefix = "hu:"
	// CapabilityEquipPrefix prefixes an equipment type a unit grants:
	// equip:reach-truck.
	CapabilityEquipPrefix = "equip:"
)

// AccessNeed is the capability for an access class.
func AccessNeed(class string) Capability { return Capability(CapabilityAccessPrefix + class) }

// HandlingNeed is the capability for a handling unit.
func HandlingNeed(unit string) Capability { return Capability(CapabilityHandlingPrefix + unit) }

// EquipNeed is the capability for an equipment type.
func EquipNeed(equipmentType string) Capability {
	return Capability(CapabilityEquipPrefix + equipmentType)
}

// IsEquipmentNeed reports whether the capability is in one of the three
// equipment namespaces with a non-empty value. The prefixes are exact
// (case-sensitive).
func (c Capability) IsEquipmentNeed() bool {
	for _, prefix := range []string{CapabilityAccessPrefix, CapabilityHandlingPrefix, CapabilityEquipPrefix} {
		if strings.HasPrefix(string(c), prefix) && len(c) > len(prefix) {
			return true
		}
	}
	return false
}
