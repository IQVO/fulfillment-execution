-- ADR 0077: the stall sweep's wait episode, two nullable columns on the task.
--
-- equipment_wait_since is when the sweep first found the Pending task waiting
-- for equipment nobody at its site holds; the grace period counts from it.
-- equipment_wait_reported_at is when that episode was reported as
-- TaskWaitingForEquipment: once per episode. Both are NULL for every existing
-- row and for every task that is not waiting. The episode ends, and both are
-- cleared, when the task stops being Pending: SaveClaim clears them in the
-- claim's own UPDATE, and the domain clears them on a release and on a lease
-- expiry. No default and no index: the sweep reads the Pending tasks with an
-- equipment need in id order (the primary key) and a pass writes a bounded
-- number of rows.
ALTER TABLE tasks
    ADD COLUMN equipment_wait_since       TIMESTAMPTZ NULL,
    ADD COLUMN equipment_wait_reported_at TIMESTAMPTZ NULL;
