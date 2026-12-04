-- Plan 05b (task 6, D11): the task's transport correlation with
-- material-flow-control and the transport command outbox.
--
-- tasks.status is bare TEXT with no CHECK constraint (migration 0001), so
-- the new 'AwaitingContainer' status value needs no constraint change.
--
-- Every transport column is nullable or defaulted: an existing row (and any
-- INSERT that names none of them) is "no transport" — TransportNone,
-- attempt 0, leg base 0 — with zero migration risk.
ALTER TABLE tasks
    ADD COLUMN container_id          TEXT NULL,
    ADD COLUMN transport_attempt     INT  NOT NULL DEFAULT 0,
    ADD COLUMN transport_request_id  TEXT NULL,
    ADD COLUMN transport_order_id    TEXT NULL,
    ADD COLUMN transport_state       TEXT NULL,
    ADD COLUMN transport_refusal     TEXT NULL,
    -- The attempt counter at the start of the current leg (the RETURN leg
    -- starts at the pick leg's last attempt): the per-leg retry budget
    -- survives a restart. The counter itself only grows.
    ADD COLUMN transport_leg_base    INT  NOT NULL DEFAULT 0;

-- The command outbox: written inside the task-mutating unit of work, drained
-- by the dispatcher outside any transaction.
--
-- payload is the ports.TransportRequest snapshot as JSON. Evolution is
-- ADDITIVE ONLY (new keys, never renamed or retyped): rows already queued
-- must keep decoding after a deploy.
--
-- created_at has NO default and is never updated: it is the clock start of
-- the attempt's same-key retry window (TRANSPORT_ATTEMPT_DEADLINE, 300 s), so
-- the value is the one the use case supplies (for a re-minted attempt: the
-- enqueue time plus the inter-attempt backoff). A now() default would put a
-- 10 minute backoff outside the window and spend the attempt on its first try.
--
-- seq is the insertion order, the tie-break of "oldest first".
CREATE TABLE transport_commands (
    id              TEXT PRIMARY KEY,
    seq             BIGINT GENERATED ALWAYS AS IDENTITY,
    task_id         TEXT NOT NULL REFERENCES tasks (id),
    kind            TEXT NOT NULL CHECK (kind IN ('REQUEST', 'CANCEL')),
    payload         JSONB NOT NULL,
    idempotency_key TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'DONE', 'FAILED')),
    attempts        INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL,
    done_at         TIMESTAMPTZ NULL
);

CREATE INDEX idx_transport_commands_due ON transport_commands (next_attempt_at, seq) WHERE status = 'PENDING';

-- A per-attempt transport_request_id is unique forever (P4-R21): enforced
-- here, not only in the use case. Only REQUEST rows: a CANCEL row names the
-- request id it cancels, by design.
CREATE UNIQUE INDEX idx_transport_commands_request
    ON transport_commands ((payload ->> 'transport_request_id')) WHERE kind = 'REQUEST';

CREATE INDEX idx_transport_commands_task ON transport_commands (task_id);
