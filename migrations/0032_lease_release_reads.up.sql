-- ADR 0076: the reads the lease release needs.
--
-- idx_tasks_lease_station serves FindClaimedByStation: a station's leased
-- tasks, in id order. tasks.lease_station_id had no index; the index is partial
-- on the claimed rows (a lease exists only for them), so it stays small while
-- most tasks are Pending or Completed.
CREATE INDEX idx_tasks_lease_station
    ON tasks (lease_station_id, (id COLLATE "C"))
    WHERE status = 'CLAIMED';

-- equipment_session_copy_open_unit_idx serves StationsWithOpenSessionOn: the
-- stations that hold an open session on a unit that stopped granting.
CREATE INDEX equipment_session_copy_open_unit_idx
    ON equipment_session_copy (unit_id)
    WHERE ended_at IS NULL;
