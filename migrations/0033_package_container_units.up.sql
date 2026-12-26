-- ADR 0077: the eaches in the case an own-container package ships in, copied
-- at seal time beside the other container columns (migration 0024). NULL for a
-- carton and for a case package sealed before this column: its quantity is
-- unknown and PackageManifested omits its lines. Nothing is backfilled.
ALTER TABLE packages ADD COLUMN container_units_per_pack INTEGER CHECK (container_units_per_pack > 0);
