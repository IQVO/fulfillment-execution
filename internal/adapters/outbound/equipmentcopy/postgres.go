package equipmentcopy

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
	"github.com/claudioed/fulfillment-execution/internal/pgtx"
)

// querier is the subset of pgx both *pgxpool.Pool and pgx.Tx satisfy.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// PostgresStore is the production equipment copy, tables equipment_unit_copy
// and equipment_session_copy (migration 0031). Writes join the transaction a
// UnitOfWork bound to ctx (internal/pgtx, the mechanism every repo in
// internal/adapters/outbound/postgres uses), so the processed-event claim and
// the copy write commit together.
type PostgresStore struct {
	pool *pgxpool.Pool
}

var (
	_ ports.EquipmentCopy           = (*PostgresStore)(nil)
	_ ports.EquipmentGrants         = (*PostgresStore)(nil)
	_ ports.EquipmentUnitLookup     = (*PostgresStore)(nil)
	_ ports.EquipmentSessions       = (*PostgresStore)(nil)
	_ ports.EquipmentActiveSessions = (*PostgresStore)(nil)
)

// NewPostgresStore constructs a PostgresStore over pool.
func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}

func (s *PostgresStore) q(ctx context.Context) querier {
	if tx, ok := pgtx.TxFrom(ctx); ok {
		return tx
	}
	return s.pool
}

const (
	// A unit row is replaced only by an equal or higher version
	// (RowsAffected is 0 otherwise).
	upsertUnitSQL = `
INSERT INTO equipment_unit_copy (unit_id, site, status, version, updated_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (unit_id) DO UPDATE SET
    site       = EXCLUDED.site,
    status     = EXCLUDED.status,
    version    = EXCLUDED.version,
    updated_at = EXCLUDED.updated_at
WHERE equipment_unit_copy.version <= EXCLUDED.version`
	// A sign-on fills in the session and keeps an end that a sign-off
	// applied first.
	startSessionSQL = `
INSERT INTO equipment_session_copy (session_id, unit_id, station_id, associate_id, capabilities, started_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (session_id) DO UPDATE SET
    unit_id      = EXCLUDED.unit_id,
    station_id   = EXCLUDED.station_id,
    associate_id = EXCLUDED.associate_id,
    capabilities = EXCLUDED.capabilities,
    started_at   = EXCLUDED.started_at`
	// A sign-off ends an open session once; for a session never seen it
	// leaves an ended placeholder with no capabilities.
	endSessionSQL = `
INSERT INTO equipment_session_copy (session_id, unit_id, station_id, associate_id, started_at, ended_at)
VALUES ($1, $2, $3, $4, $5, $5)
ON CONFLICT (session_id) DO UPDATE SET ended_at = EXCLUDED.ended_at
WHERE equipment_session_copy.ended_at IS NULL`
	// The occupant and the station must both match, the instant must fall
	// in [started_at, ended_at), and the unit must be usable or unknown.
	// The same match as grantsSQL, one row per session, with the unit's status
	// (NULL when the copy has no row for it). Ordered like the memory store.
	activeSessionsSQL = `
SELECT s.session_id, s.unit_id, s.started_at, s.capabilities, u.status
FROM equipment_session_copy s
LEFT JOIN equipment_unit_copy u ON u.unit_id = s.unit_id
WHERE s.station_id = $1
  AND s.associate_id = $2
  AND s.started_at <= $3
  AND (s.ended_at IS NULL OR $3 < s.ended_at)
ORDER BY s.started_at, s.session_id COLLATE "C"`
	grantsSQL = `
SELECT s.capabilities
FROM equipment_session_copy s
LEFT JOIN equipment_unit_copy u ON u.unit_id = s.unit_id
WHERE s.station_id = $1
  AND s.associate_id = $2
  AND s.started_at <= $3
  AND (s.ended_at IS NULL OR $3 < s.ended_at)
  AND (u.unit_id IS NULL OR u.status IN ('AVAILABLE', 'IN_USE'))`
)

// nullable is the stored form of an optional id: NULL when absent.
func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// RecordUnitStatus implements ports.EquipmentCopy.
func (s *PostgresStore) RecordUnitStatus(ctx context.Context, rec ports.EquipmentUnitStatus) (bool, error) {
	tag, err := s.q(ctx).Exec(ctx, upsertUnitSQL, rec.UnitId, rec.Site, rec.Status, rec.Version, rec.At)
	if err != nil {
		return false, fmt.Errorf("equipmentcopy: record status of unit %s: %w", rec.UnitId, err)
	}
	return tag.RowsAffected() > 0, nil
}

// UnitStatusOf implements ports.EquipmentUnitLookup.
func (s *PostgresStore) UnitStatusOf(ctx context.Context, unitId string) (string, int64, bool, error) {
	var (
		status  string
		version int64
	)
	err := s.q(ctx).QueryRow(ctx, `SELECT status, version FROM equipment_unit_copy WHERE unit_id = $1`, unitId).Scan(&status, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", 0, false, nil
	}
	if err != nil {
		return "", 0, false, fmt.Errorf("equipmentcopy: read unit %s: %w", unitId, err)
	}
	return status, version, true, nil
}

// StartSession implements ports.EquipmentCopy.
func (s *PostgresStore) StartSession(ctx context.Context, rec ports.EquipmentSessionStart) (bool, error) {
	tag, err := s.q(ctx).Exec(ctx, startSessionSQL, rec.SessionId, rec.UnitId, nullable(rec.StationId), rec.AssociateId,
		sortedCapabilities(rec.Capabilities), rec.StartedAt)
	if err != nil {
		return false, fmt.Errorf("equipmentcopy: start session %s: %w", rec.SessionId, err)
	}
	return tag.RowsAffected() > 0, nil
}

// EndSession implements ports.EquipmentCopy.
func (s *PostgresStore) EndSession(ctx context.Context, rec ports.EquipmentSessionEnd) (bool, error) {
	tag, err := s.q(ctx).Exec(ctx, endSessionSQL, rec.SessionId, rec.UnitId, nullable(rec.StationId), rec.AssociateId, rec.EndedAt)
	if err != nil {
		return false, fmt.Errorf("equipmentcopy: end session %s: %w", rec.SessionId, err)
	}
	return tag.RowsAffected() > 0, nil
}

// GrantsFor implements ports.EquipmentGrants.
func (s *PostgresStore) GrantsFor(ctx context.Context, stationId shared.StationId, occupant station.OccupantId, when time.Time) (shared.CapabilitySet, error) {
	rows, err := s.q(ctx).Query(ctx, grantsSQL, string(stationId), string(occupant), when)
	if err != nil {
		return nil, fmt.Errorf("equipmentcopy: read grants at station %s: %w", stationId, err)
	}
	defer rows.Close()
	out := make(shared.CapabilitySet)
	for rows.Next() {
		var caps []string
		if err := rows.Scan(&caps); err != nil {
			return nil, fmt.Errorf("equipmentcopy: scan grants at station %s: %w", stationId, err)
		}
		for _, c := range caps {
			out[shared.Capability(c)] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("equipmentcopy: read grants at station %s: %w", stationId, err)
	}
	return out, nil
}

// StationsWithOpenSessionOn implements ports.EquipmentSessions. The partial
// index equipment_session_copy_open_unit_idx (migration 0032) serves it.
func (s *PostgresStore) StationsWithOpenSessionOn(ctx context.Context, unitId string) ([]shared.StationId, error) {
	rows, err := s.q(ctx).Query(ctx, `
SELECT DISTINCT station_id COLLATE "C" FROM equipment_session_copy
WHERE unit_id = $1 AND ended_at IS NULL AND station_id IS NOT NULL
ORDER BY 1`, unitId)
	if err != nil {
		return nil, fmt.Errorf("equipmentcopy: read open sessions of unit %s: %w", unitId, err)
	}
	defer rows.Close()
	out := []shared.StationId{}
	for rows.Next() {
		var st string
		if err := rows.Scan(&st); err != nil {
			return nil, fmt.Errorf("equipmentcopy: scan open sessions of unit %s: %w", unitId, err)
		}
		out = append(out, shared.StationId(st))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("equipmentcopy: read open sessions of unit %s: %w", unitId, err)
	}
	return out, nil
}

// StationOfSession implements ports.EquipmentSessions.
func (s *PostgresStore) StationOfSession(ctx context.Context, sessionId string) (shared.StationId, bool, error) {
	var st *string
	err := s.q(ctx).QueryRow(ctx, `SELECT station_id FROM equipment_session_copy WHERE session_id = $1`, sessionId).Scan(&st)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && st == nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("equipmentcopy: read station of session %s: %w", sessionId, err)
	}
	return shared.StationId(*st), true, nil
}

// ActiveSessionsOf implements ports.EquipmentActiveSessions.
func (s *PostgresStore) ActiveSessionsOf(ctx context.Context, stationId shared.StationId, occupant station.OccupantId, when time.Time) ([]ports.EquipmentActiveSession, error) {
	rows, err := s.q(ctx).Query(ctx, activeSessionsSQL, string(stationId), string(occupant), when)
	if err != nil {
		return nil, fmt.Errorf("equipmentcopy: read active sessions at station %s: %w", stationId, err)
	}
	defer rows.Close()
	out := []ports.EquipmentActiveSession{}
	for rows.Next() {
		var (
			rec    ports.EquipmentActiveSession
			caps   []string
			status *string
		)
		if err := rows.Scan(&rec.SessionId, &rec.UnitId, &rec.StartedAt, &caps, &status); err != nil {
			return nil, fmt.Errorf("equipmentcopy: scan active sessions at station %s: %w", stationId, err)
		}
		rec.Capabilities = make(shared.CapabilitySet, len(caps))
		for _, c := range caps {
			rec.Capabilities[shared.Capability(c)] = struct{}{}
		}
		if status != nil {
			rec.UnitStatus, rec.UnitKnown = *status, true
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("equipmentcopy: read active sessions at station %s: %w", stationId, err)
	}
	return out, nil
}
