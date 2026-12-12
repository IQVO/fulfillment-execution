DROP TABLE IF EXISTS transport_commands;
ALTER TABLE tasks
    DROP COLUMN IF EXISTS transport_leg_base,
    DROP COLUMN IF EXISTS transport_refusal,
    DROP COLUMN IF EXISTS transport_state,
    DROP COLUMN IF EXISTS transport_order_id,
    DROP COLUMN IF EXISTS transport_request_id,
    DROP COLUMN IF EXISTS transport_attempt,
    DROP COLUMN IF EXISTS container_id;
