package equipmentcopy

import (
	"context"
	"fmt"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
)

var (
	_ ports.EquipmentSiteGrants = (*MemoryStore)(nil)
	_ ports.EquipmentSiteGrants = (*PostgresStore)(nil)
)

// siteGrantsSQL is the union read of ADR 0077: the sessions open at the
// instant, on a unit whose site is the one asked for and whose status grants.
// The unit row is required (INNER JOIN): the site is the unit's, and a session
// whose unit has no row cannot be placed at any site. It must agree with
// grantsSQL on what "usable" and "open" mean.
const siteGrantsSQL = `
SELECT s.capabilities
FROM equipment_session_copy s
JOIN equipment_unit_copy u ON u.unit_id = s.unit_id
WHERE u.site = $1
  AND s.started_at <= $2
  AND (s.ended_at IS NULL OR $2 < s.ended_at)
  AND u.status IN ('AVAILABLE', 'IN_USE')`

// GrantsAtSite implements ports.EquipmentSiteGrants.
func (s *PostgresStore) GrantsAtSite(ctx context.Context, site string, when time.Time) (shared.CapabilitySet, error) {
	rows, err := s.q(ctx).Query(ctx, siteGrantsSQL, site, when)
	if err != nil {
		return nil, fmt.Errorf("equipmentcopy: read grants at site %s: %w", site, err)
	}
	defer rows.Close()
	out := make(shared.CapabilitySet)
	for rows.Next() {
		var caps []string
		if err := rows.Scan(&caps); err != nil {
			return nil, fmt.Errorf("equipmentcopy: scan grants at site %s: %w", site, err)
		}
		for _, c := range caps {
			out[shared.Capability(c)] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("equipmentcopy: read grants at site %s: %w", site, err)
	}
	return out, nil
}

// GrantsAtSite implements ports.EquipmentSiteGrants.
func (s *MemoryStore) GrantsAtSite(_ context.Context, site string, when time.Time) (shared.CapabilitySet, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := instant(when)
	out := make(shared.CapabilitySet)
	for _, row := range s.sessions {
		unit, ok := s.units[row.unitId]
		if !ok || unit.site != site || !usableStatus(unit.status) {
			continue
		}
		if now.Before(row.from) || (row.until != nil && !now.Before(*row.until)) {
			continue
		}
		for _, c := range row.caps {
			out[shared.Capability(c)] = struct{}{}
		}
	}
	return out, nil
}
