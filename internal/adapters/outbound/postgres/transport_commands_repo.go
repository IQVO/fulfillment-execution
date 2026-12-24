package postgres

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
)

// requestIndex is the unique index that makes a transport_request_id unique
// forever among REQUEST rows (migration 0029, P4-R21).
const requestIndex = "idx_transport_commands_request"

// TransportCommands is the pgxpool-backed ports.TransportCommands: the
// command outbox of plan 05b. Enqueue runs on the querier the ctx carries, so
// inside a unit of work it commits (or rolls back) with the task mutation;
// the dispatcher's calls run on the pool, outside any transaction.
//
// The repo stores and never computes policy: next_attempt_at, attempts and
// created_at are whatever the use case supplies. created_at in particular is
// written once, as supplied, and never updated (the 300 s same-key deadline
// reads it).
type TransportCommands struct{ pool *pgxpool.Pool }

// NewTransportCommands constructs a TransportCommands over pool.
func NewTransportCommands(pool *pgxpool.Pool) *TransportCommands {
	return &TransportCommands{pool: pool}
}

// transportPayload is the JSONB snapshot of a ports.TransportRequest.
// Evolution is additive only: rows already queued must keep decoding.
type transportPayload struct {
	RequestID      string    `json:"transport_request_id"`
	ContainerID    string    `json:"container_id"`
	Source         string    `json:"source"`
	Destination    string    `json:"destination"`
	Purpose        string    `json:"purpose"`
	Priority       string    `json:"priority"`
	DueBy          time.Time `json:"due_by"`
	IdempotencyKey string    `json:"idempotency_key"`
}

const commandColumns = `id, task_id, kind, payload, idempotency_key, attempts, next_attempt_at, created_at`

// Enqueue stores cmd PENDING. An id already present is a no-op (the first
// row, and so its created_at, wins); a different command id carrying an
// already enqueued REQUEST transport_request_id is ports.ErrTransportRequestExists.
func (r *TransportCommands) Enqueue(ctx context.Context, cmd ports.TransportCommand) error {
	p := cmd.Payload
	payload, err := json.Marshal(transportPayload{RequestID: p.RequestID, ContainerID: p.ContainerID, Source: p.Source,
		Destination: p.Destination, Purpose: p.Purpose, Priority: p.Priority, DueBy: p.DueBy, IdempotencyKey: p.IdempotencyKey})
	if err != nil {
		return fmt.Errorf("transport command %s: encode payload: %w", cmd.ID, err)
	}
	_, err = querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO transport_commands (id, task_id, kind, payload, idempotency_key, attempts, next_attempt_at, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (id) DO NOTHING
	`, cmd.ID, cmd.TaskID, string(cmd.Kind), payload, cmd.IdempotencyKey, cmd.Attempts, cmd.NextAttemptAt, cmd.CreatedAt)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == requestIndex {
		return fmt.Errorf("%w: %s", ports.ErrTransportRequestExists, p.RequestID)
	}
	return err
}

// Due returns up to limit PENDING rows due at now, oldest first (ties in
// insertion order). A limit of 0 or less is no limit.
func (r *TransportCommands) Due(ctx context.Context, now time.Time, limit int) ([]ports.TransportCommand, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT `+commandColumns+`
		FROM transport_commands
		WHERE status = 'PENDING' AND next_attempt_at <= $1
		ORDER BY next_attempt_at, seq
		LIMIT NULLIF($2::int, 0)
	`, now, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ports.TransportCommand
	for rows.Next() {
		c, err := scanCommand(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// FindByID returns the row (any status), or nil when absent.
func (r *TransportCommands) FindByID(ctx context.Context, id string) (*ports.TransportCommand, error) {
	c, err := scanCommand(querierFrom(ctx, r.pool).QueryRow(ctx, `SELECT `+commandColumns+` FROM transport_commands WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

// Reschedule keeps the row's status and sets the next time and try count;
// created_at is untouched.
func (r *TransportCommands) Reschedule(ctx context.Context, id string, next time.Time, attempts int) error {
	_, err := querierFrom(ctx, r.pool).Exec(ctx, `UPDATE transport_commands SET next_attempt_at = $2, attempts = $3 WHERE id = $1`, id, next, attempts)
	return err
}

// Retract closes (FAILED) a PENDING row that was never tried and whose first
// send is still in the future — one compare-and-set, so it cannot race the
// dispatcher into closing a row that is being sent. It reports whether it did.
func (r *TransportCommands) Retract(ctx context.Context, id string, now time.Time) (bool, error) {
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
		UPDATE transport_commands SET status = 'FAILED', done_at = $2
		WHERE id = $1 AND status = 'PENDING' AND attempts = 0 AND next_attempt_at > $2
	`, id, now)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// MarkDone closes the row as done.
func (r *TransportCommands) MarkDone(ctx context.Context, id string, at time.Time) error {
	return r.close(ctx, id, "DONE", at)
}

// MarkFailed closes the row as failed.
func (r *TransportCommands) MarkFailed(ctx context.Context, id string, at time.Time) error {
	return r.close(ctx, id, "FAILED", at)
}

func (r *TransportCommands) close(ctx context.Context, id, status string, at time.Time) error {
	_, err := querierFrom(ctx, r.pool).Exec(ctx, `UPDATE transport_commands SET status = $2, done_at = $3 WHERE id = $1`, id, status, at)
	return err
}

func scanCommand(row rowScanner) (ports.TransportCommand, error) {
	var (
		c       ports.TransportCommand
		kind    string
		payload []byte
	)
	if err := row.Scan(&c.ID, &c.TaskID, &kind, &payload, &c.IdempotencyKey, &c.Attempts, &c.NextAttemptAt, &c.CreatedAt); err != nil {
		return ports.TransportCommand{}, err
	}
	var p transportPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return ports.TransportCommand{}, fmt.Errorf("transport command %s: decode payload: %w", c.ID, err)
	}
	c.Kind = ports.TransportCommandKind(kind)
	c.Payload = ports.TransportRequest{RequestID: p.RequestID, ContainerID: p.ContainerID, Source: p.Source,
		Destination: p.Destination, Purpose: p.Purpose, Priority: p.Priority, DueBy: p.DueBy, IdempotencyKey: p.IdempotencyKey}
	return c, nil
}
