-- ADR 0073: the local copy of facility-layout facts that decide what
-- equipment a task needs (ADR 0072), fed by the consumer of
-- warehouse.facility.events and read when a task is created. Dedupe of
-- CloudEvents ids reuses processed_events (migration 0002).
--
-- aisle_access_copy: one row per aisle, the FULL state of the aisle's access
-- profile from AisleAccessProfileDeclared. The event replaces the row; when
-- it carries neither field the profile was cleared and the row is deleted, so
-- a missing row means "no requirement". level_access is a JSON object keyed by
-- the exact level segment of a location code ("06"), NULL when no level is
-- named. updated_at is the instant the producer declared the profile (NOT the
-- time of the write): an occurrence older than the stored one is ignored.
CREATE TABLE aisle_access_copy (
    aisle_id     TEXT PRIMARY KEY,
    site_code    TEXT NOT NULL,
    access_class TEXT NULL,
    level_access JSONB NULL,
    updated_at   TIMESTAMPTZ NOT NULL,
    CONSTRAINT aisle_access_copy_not_empty CHECK (access_class IS NOT NULL OR level_access IS NOT NULL),
    CONSTRAINT aisle_access_copy_levels_object CHECK (level_access IS NULL OR jsonb_typeof(level_access) = 'object')
);

-- slot_handling_unit_copy: the handling unit (EACH, CASE or PALLET) a slot
-- takes, from LocationSlotRegistered (optional field) and
-- LocationSlotHandlingUnitDeclared; the row is deleted on
-- LocationSlotDecommissioned. A missing row means "no requirement".
-- updated_at is the producer's instant of the applied fact, with the same
-- stale-occurrence guard as above.
CREATE TABLE slot_handling_unit_copy (
    location_code TEXT PRIMARY KEY,
    handling_unit TEXT NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL
);
