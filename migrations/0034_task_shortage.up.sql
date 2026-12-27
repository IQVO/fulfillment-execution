-- ADR 0080: the short-pick report of a SHORTED task. NULL for every other task.
-- tasks.status has no CHECK constraint, so 'SHORTED' needs no change there.
ALTER TABLE tasks
    ADD COLUMN shortage_reason TEXT,
    ADD COLUMN shortage_picked_quantity INTEGER CHECK (shortage_picked_quantity >= 0),
    ADD COLUMN shortage_bin TEXT,
    ADD COLUMN shortage_sku TEXT;
