-- ADR 0081: a COUNT task's work and result. NULL for every other task.
ALTER TABLE tasks
    ADD COLUMN count_task_id TEXT,
    ADD COLUMN count_bin TEXT,
    ADD COLUMN count_sku TEXT,
    ADD COLUMN count_reason TEXT,
    ADD COLUMN counted_quantity INTEGER CHECK (counted_quantity >= 0);
