package layoutcopy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/domain/equipmentneed"
	"github.com/claudioed/fulfillment-execution/internal/pgtx"
)

// querier is the subset of pgx both *pgxpool.Pool and pgx.Tx satisfy.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// PostgresStore is the production layout copy, tables aisle_access_copy and
// slot_handling_unit_copy (migration 0030). Writes join the transaction a
// UnitOfWork bound to ctx (internal/pgtx, the same mechanism every repo in
// internal/adapters/outbound/postgres uses), so the processed-event claim and
// the copy write commit together.
type PostgresStore struct {
	pool *pgxpool.Pool
}

var (
	_ ports.LayoutCopy             = (*PostgresStore)(nil)
	_ ports.AisleAccessLookup      = (*PostgresStore)(nil)
	_ ports.SlotHandlingUnitLookup = (*PostgresStore)(nil)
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

// The stale-occurrence guard: a row is replaced or deleted only when the
// stored instant is not after the incoming one (RowsAffected is 0 otherwise).
const (
	upsertAisleSQL = `
INSERT INTO aisle_access_copy (aisle_id, site_code, access_class, level_access, updated_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (aisle_id) DO UPDATE SET
    site_code    = EXCLUDED.site_code,
    access_class = EXCLUDED.access_class,
    level_access = EXCLUDED.level_access,
    updated_at   = EXCLUDED.updated_at
WHERE aisle_access_copy.updated_at <= EXCLUDED.updated_at`
	deleteAisleSQL = `DELETE FROM aisle_access_copy WHERE aisle_id = $1 AND updated_at <= $2`
	upsertSlotSQL  = `
INSERT INTO slot_handling_unit_copy (location_code, handling_unit, updated_at)
VALUES ($1, $2, $3)
ON CONFLICT (location_code) DO UPDATE SET
    handling_unit = EXCLUDED.handling_unit,
    updated_at    = EXCLUDED.updated_at
WHERE slot_handling_unit_copy.updated_at <= EXCLUDED.updated_at`
	deleteSlotSQL = `DELETE FROM slot_handling_unit_copy WHERE location_code = $1 AND updated_at <= $2`
)

// ReplaceAisleAccess implements ports.LayoutCopy.
func (s *PostgresStore) ReplaceAisleAccess(ctx context.Context, rec ports.AisleAccessRecord) (bool, error) {
	if rec.Cleared() {
		tag, err := s.q(ctx).Exec(ctx, deleteAisleSQL, rec.AisleId, rec.DeclaredAt)
		if err != nil {
			return false, fmt.Errorf("layoutcopy: clear aisle %s: %w", rec.AisleId, err)
		}
		return tag.RowsAffected() > 0, nil
	}
	var class, levels any
	if rec.AccessClass != "" {
		class = rec.AccessClass
	}
	if len(rec.LevelAccess) > 0 {
		raw, err := json.Marshal(rec.LevelAccess)
		if err != nil {
			return false, fmt.Errorf("layoutcopy: encode levels of aisle %s: %w", rec.AisleId, err)
		}
		levels = raw
	}
	tag, err := s.q(ctx).Exec(ctx, upsertAisleSQL, rec.AisleId, rec.SiteCode, class, levels, rec.DeclaredAt)
	if err != nil {
		return false, fmt.Errorf("layoutcopy: replace aisle %s: %w", rec.AisleId, err)
	}
	return tag.RowsAffected() > 0, nil
}

// AccessProfileOf implements ports.AisleAccessLookup: ok=false with a nil
// error when the copy has no row for the aisle, an error when the read fails.
func (s *PostgresStore) AccessProfileOf(ctx context.Context, aisleId string) (equipmentneed.AisleProfile, bool, error) {
	var (
		class  *string
		levels []byte
	)
	err := s.q(ctx).QueryRow(ctx,
		`SELECT access_class, level_access FROM aisle_access_copy WHERE aisle_id = $1`, aisleId,
	).Scan(&class, &levels)
	if errors.Is(err, pgx.ErrNoRows) {
		return equipmentneed.AisleProfile{}, false, nil
	}
	if err != nil {
		return equipmentneed.AisleProfile{}, false, fmt.Errorf("layoutcopy: read aisle %s: %w", aisleId, err)
	}
	var p equipmentneed.AisleProfile
	if class != nil {
		p.AccessClass = *class
	}
	if levels != nil {
		if err := json.Unmarshal(levels, &p.LevelAccess); err != nil {
			return equipmentneed.AisleProfile{}, false, fmt.Errorf("layoutcopy: decode levels of aisle %s: %w", aisleId, err)
		}
	}
	return p, true, nil
}

// SetSlotHandlingUnit implements ports.LayoutCopy.
func (s *PostgresStore) SetSlotHandlingUnit(ctx context.Context, rec ports.SlotHandlingUnitRecord) (bool, error) {
	tag, err := s.q(ctx).Exec(ctx, upsertSlotSQL, rec.LocationCode, rec.HandlingUnit, rec.At)
	if err != nil {
		return false, fmt.Errorf("layoutcopy: set unit of slot %s: %w", rec.LocationCode, err)
	}
	return tag.RowsAffected() > 0, nil
}

// RemoveSlot implements ports.LayoutCopy.
func (s *PostgresStore) RemoveSlot(ctx context.Context, locationCode string, at time.Time) (bool, error) {
	tag, err := s.q(ctx).Exec(ctx, deleteSlotSQL, locationCode, at)
	if err != nil {
		return false, fmt.Errorf("layoutcopy: remove slot %s: %w", locationCode, err)
	}
	return tag.RowsAffected() > 0, nil
}

// HandlingUnitOf implements ports.SlotHandlingUnitLookup.
func (s *PostgresStore) HandlingUnitOf(ctx context.Context, locationCode string) (string, bool, error) {
	var unit string
	err := s.q(ctx).QueryRow(ctx,
		`SELECT handling_unit FROM slot_handling_unit_copy WHERE location_code = $1`, locationCode,
	).Scan(&unit)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("layoutcopy: read slot %s: %w", locationCode, err)
	}
	return unit, true, nil
}
