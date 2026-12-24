package memory

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

// Status of a stored transport command row.
const (
	StatusPending = "PENDING"
	StatusDone    = "DONE"
	StatusFailed  = "FAILED"
)

type commandRow struct {
	cmd    ports.TransportCommand
	status string
	seq    int
}

// TransportCommands is a thread-safe in-memory ports.TransportCommands: the
// command outbox of plan 05b as the unit-test harness sees it. Like the
// other memory doubles it has no transactional backing.
type TransportCommands struct {
	mu   sync.Mutex
	rows map[string]*commandRow
	seq  int
}

// NewTransportCommands constructs an empty store.
func NewTransportCommands() *TransportCommands {
	return &TransportCommands{rows: map[string]*commandRow{}}
}

// Enqueue stores cmd PENDING; an id already present is a no-op (the first
// row, and so its CreatedAt, wins).
func (s *TransportCommands) Enqueue(_ context.Context, cmd ports.TransportCommand) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.rows[cmd.ID]; ok {
		return nil
	}
	if cmd.Kind == ports.TransportCommandRequest {
		for _, r := range s.rows {
			if r.cmd.Kind == ports.TransportCommandRequest && r.cmd.Payload.RequestID == cmd.Payload.RequestID {
				return ports.ErrTransportRequestExists
			}
		}
	}
	s.seq++
	s.rows[cmd.ID] = &commandRow{cmd: cmd, status: StatusPending, seq: s.seq}
	return nil
}

// Due returns up to limit PENDING rows due at now, oldest first.
func (s *TransportCommands) Due(_ context.Context, now time.Time, limit int) ([]ports.TransportCommand, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var due []*commandRow
	for _, r := range s.rows {
		if r.status == StatusPending && !r.cmd.NextAttemptAt.After(now) {
			due = append(due, r)
		}
	}
	sort.Slice(due, func(i, j int) bool {
		if !due[i].cmd.NextAttemptAt.Equal(due[j].cmd.NextAttemptAt) {
			return due[i].cmd.NextAttemptAt.Before(due[j].cmd.NextAttemptAt)
		}
		return due[i].seq < due[j].seq
	})
	if limit > 0 && len(due) > limit {
		due = due[:limit]
	}
	out := make([]ports.TransportCommand, len(due))
	for i, r := range due {
		out[i] = r.cmd
	}
	return out, nil
}

// FindByID returns a copy of the row's command, or nil.
func (s *TransportCommands) FindByID(_ context.Context, id string) (*ports.TransportCommand, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.rows[id]
	if !ok {
		return nil, nil
	}
	cp := r.cmd
	return &cp, nil
}

// Reschedule keeps the row PENDING with a new next time and try count; the
// row's CreatedAt is untouched.
func (s *TransportCommands) Reschedule(_ context.Context, id string, next time.Time, attempts int) error {
	return s.update(id, func(r *commandRow) {
		r.cmd.NextAttemptAt, r.cmd.Attempts = next, attempts
	})
}

// Retract closes a PENDING row whose first send is still in the future.
func (s *TransportCommands) Retract(_ context.Context, id string, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.rows[id]
	if !ok || r.status != StatusPending || r.cmd.Attempts != 0 || !r.cmd.NextAttemptAt.After(now) {
		return false, nil
	}
	r.status = StatusFailed
	return true, nil
}

// MarkDone closes the row.
func (s *TransportCommands) MarkDone(_ context.Context, id string, _ time.Time) error {
	return s.update(id, func(r *commandRow) { r.status = StatusDone })
}

// MarkFailed closes the row as failed.
func (s *TransportCommands) MarkFailed(_ context.Context, id string, _ time.Time) error {
	return s.update(id, func(r *commandRow) { r.status = StatusFailed })
}

func (s *TransportCommands) update(id string, fn func(*commandRow)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.rows[id]; ok {
		fn(r)
	}
	return nil
}

// StatusOf returns the row's status ("" when absent), for assertions.
func (s *TransportCommands) StatusOf(id string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.rows[id]; ok {
		return r.status
	}
	return ""
}

// All returns every stored command in enqueue order, for assertions.
func (s *TransportCommands) All() []ports.TransportCommand {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows := make([]*commandRow, 0, len(s.rows))
	for _, r := range s.rows {
		rows = append(rows, r)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].seq < rows[j].seq })
	out := make([]ports.TransportCommand, len(rows))
	for i, r := range rows {
		out[i] = r.cmd
	}
	return out
}

// Kicker is a ports.TransportKicker that counts kicks.
type Kicker struct {
	mu sync.Mutex
	n  int
}

// NewKicker constructs a Kicker.
func NewKicker() *Kicker { return &Kicker{} }

// Kick records one kick.
func (k *Kicker) Kick() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.n++
}

// Count returns the kicks so far.
func (k *Kicker) Count() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.n
}
