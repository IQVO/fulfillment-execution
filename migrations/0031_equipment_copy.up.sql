-- ADR 0074: the local copy of equipment-management facts that decide what
-- the person at a station holds (ADR 0072), fed by the consumer of
-- warehouse.equipment-management.events and read when a claim is made. Dedupe
-- of CloudEvents ids reuses processed_events (migration 0002). Opaque ids and
-- codes only: no name, no licence, no free text.
--
-- equipment_unit_copy: one row per unit heard of, the status after the
-- producer's last command and the producer's version of the unit. A row is
-- replaced only by an equal or higher version; a unit with no row is usable.
-- updated_at is the producer's instant of the fact, not the time of the write.
CREATE TABLE equipment_unit_copy (
    unit_id    TEXT PRIMARY KEY,
    site       TEXT NOT NULL,
    status     TEXT NOT NULL,
    version    BIGINT NOT NULL CHECK (version >= 1),
    updated_at TIMESTAMPTZ NOT NULL
);

-- equipment_session_copy: one row per session id (a sign-on is always a new
-- session, never a replay of an earlier one). capabilities is the snapshot the
-- unit held at sign-on in this context's vocabulary; station_id is NULL when
-- the person signed on without one; ended_at is NULL while the session is open.
-- A session ended before its sign-on was applied has no capabilities until it
-- is, and started_at equals ended_at until then.
CREATE TABLE equipment_session_copy (
    session_id   TEXT PRIMARY KEY,
    unit_id      TEXT NOT NULL,
    station_id   TEXT NULL,
    associate_id TEXT NOT NULL,
    capabilities TEXT[] NOT NULL DEFAULT '{}',
    started_at   TIMESTAMPTZ NOT NULL,
    ended_at     TIMESTAMPTZ NULL
);

CREATE INDEX equipment_session_copy_open_station_idx
    ON equipment_session_copy (station_id)
    WHERE ended_at IS NULL;
