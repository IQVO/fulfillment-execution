package task_test

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

var propStations = []shared.StationId{"s1", "s2", "s3"}

var propCapabilities = []shared.Capability{"pick", "pack", "hazmat"}

// leaseModel is the oracle for the claim/lease core of a Task (AGENTS.md: at-most-once claim,
// expiry frees the task, only the owner renews or completes, expiry is inclusive). It is
// advanced by the documented rules alone, with its own clock: every action moves time forward.
type leaseModel struct {
	tk       *task.Task
	required shared.CapabilitySet
	cpt      time.Time
	clock    time.Time

	status task.Status
	owner  shared.StationId
	expiry time.Time
}

func (m *leaseModel) expired() bool { return !m.clock.Before(m.expiry) }

// tick moves the clock forward by 0..90s (0 hits the inclusive-expiry boundary) and returns it.
func (m *leaseModel) tick(t *rapid.T) time.Time {
	m.clock = m.clock.Add(time.Duration(rapid.Int64Range(0, 90).Draw(t, "tickSec")) * time.Second)
	return m.clock
}

func (m *leaseModel) free() { m.status, m.owner = task.Pending, "" }

func (m *leaseModel) station(t *rapid.T) shared.StationId {
	return rapid.SampledFrom(propStations).Draw(t, "station")
}

func (m *leaseModel) mustBe(t *rapid.T, op string, got, want error) {
	if !errors.Is(got, want) {
		t.Fatalf("%s at %s (model %s owner %q expiry %s): got %v, want %v", op, m.clock.Format(time.TimeOnly), m.status, m.owner, m.expiry.Format(time.TimeOnly), got, want)
	}
}

func (m *leaseModel) claim(t *rapid.T) {
	st := m.station(t)
	caps := shared.NewCapabilitySet(rapid.SliceOfNDistinct(rapid.SampledFrom(propCapabilities), 0, 3, func(c shared.Capability) string { return string(c) }).Draw(t, "caps")...)
	dur := time.Duration(rapid.Int64Range(1, 120).Draw(t, "leaseSec")) * time.Second
	now := m.tick(t)
	err := m.tk.Claim(st, caps, now, dur)
	if m.status == task.Claimed && m.expired() {
		m.free()
	}
	switch {
	case m.status == task.Completed:
		m.mustBe(t, "claim", err, task.ErrAlreadyCompleted)
	case m.status == task.Claimed:
		m.mustBe(t, "claim", err, task.ErrAlreadyClaimed)
	case !caps.HasAll(m.required):
		m.mustBe(t, "claim", err, task.ErrCapabilityMismatch)
	default:
		m.mustBe(t, "claim", err, nil)
		m.status, m.owner, m.expiry = task.Claimed, st, now.Add(dur)
	}
}

func (m *leaseModel) renew(t *rapid.T) {
	st := m.station(t)
	dur := time.Duration(rapid.Int64Range(1, 120).Draw(t, "leaseSec")) * time.Second
	now := m.tick(t)
	err := m.tk.RenewLease(st, now, dur)
	switch {
	case m.status == task.Completed:
		m.mustBe(t, "renew", err, task.ErrAlreadyCompleted)
	case m.status == task.Pending:
		m.mustBe(t, "renew", err, task.ErrNotClaimed)
	case m.expired():
		m.mustBe(t, "renew", err, task.ErrNotClaimed)
		m.free()
	case st != m.owner:
		m.mustBe(t, "renew", err, task.ErrNotOwner)
	default:
		m.mustBe(t, "renew", err, nil)
		m.expiry = now.Add(dur)
	}
}

func (m *leaseModel) complete(t *rapid.T) {
	st := m.station(t)
	now := m.tick(t)
	err := m.tk.Complete(st, now)
	switch {
	case m.status == task.Completed:
		m.mustBe(t, "complete", err, task.ErrAlreadyCompleted)
	case m.status == task.Pending:
		m.mustBe(t, "complete", err, task.ErrNotClaimed)
	case m.expired():
		m.mustBe(t, "complete", err, task.ErrNotClaimed)
		m.free()
	case st != m.owner:
		m.mustBe(t, "complete", err, task.ErrNotOwner)
	default:
		m.mustBe(t, "complete", err, nil)
		m.status, m.owner = task.Completed, ""
	}
}

// verify is read-only: it never changes the task, whatever it answers.
func (m *leaseModel) verify(t *rapid.T) {
	st := m.station(t)
	now := m.tick(t)
	err := m.tk.VerifyHeldBy(st, now)
	switch {
	case m.status != task.Claimed || m.expired():
		m.mustBe(t, "verify", err, task.ErrNotClaimed)
	case st != m.owner:
		m.mustBe(t, "verify", err, task.ErrNotOwner)
	default:
		m.mustBe(t, "verify", err, nil)
	}
}

func (m *leaseModel) sweep(t *rapid.T) {
	now := m.tick(t)
	freed := m.tk.ExpireLeaseIfDue(now)
	want := m.status == task.Claimed && m.expired()
	if freed != want {
		t.Fatalf("ExpireLeaseIfDue = %v, want %v (model %s, expiry %s, now %s)", freed, want, m.status, m.expiry, m.clock)
	}
	if want {
		m.free()
	}
}

// check holds after every action: the aggregate agrees with the model, a lease exists exactly
// while Claimed, and availability / CPT-miss follow their documented definitions.
func (m *leaseModel) check(t *rapid.T) {
	if m.tk.Status() != m.status {
		t.Fatalf("status %s, model %s", m.tk.Status(), m.status)
	}
	lease := m.tk.Lease()
	if (lease != nil) != (m.status == task.Claimed) {
		t.Fatalf("lease %+v while status %s", lease, m.status)
	}
	if lease != nil && (lease.StationId != m.owner || !lease.Expiry.Equal(m.expiry)) {
		t.Fatalf("lease %+v, model owner %q expiry %s", lease, m.owner, m.expiry)
	}
	wantAvail := m.status == task.Pending || (m.status == task.Claimed && m.expired())
	if got := m.tk.IsAvailable(m.clock); got != wantAvail {
		t.Fatalf("IsAvailable = %v, want %v", got, wantAvail)
	}
	wantMissed := m.status != task.Completed && !m.clock.Before(m.cpt)
	if got := m.tk.IsCPTMissed(m.clock); got != wantMissed {
		t.Fatalf("IsCPTMissed = %v, want %v", got, wantMissed)
	}
}

// TestTaskLeaseLifecycleProp drives one task through random Claim / RenewLease / Complete /
// VerifyHeldBy / ExpireLeaseIfDue calls by random stations at random times and checks it against
// the lease model: a task is never held by two stations, only the owner of an unexpired lease
// can renew or complete, a Completed task never changes again, and a refused call changes nothing.
func TestTaskLeaseLifecycleProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		start := time.Unix(rapid.Int64Range(0, 2_000_000_000).Draw(t, "start"), 0).UTC()
		required := shared.NewCapabilitySet(rapid.SliceOfNDistinct(rapid.SampledFrom(propCapabilities), 0, 2, func(c shared.Capability) string { return string(c) }).Draw(t, "required")...)
		cpt := start.Add(time.Duration(rapid.Int64Range(0, 600).Draw(t, "cptSec")) * time.Second)
		m := &leaseModel{
			tk:       task.New("t-1", task.Pick, shared.NewCPT(cpt), "order-1", required, false, false),
			required: required, cpt: cpt, clock: start, status: task.Pending,
		}
		t.Repeat(map[string]func(*rapid.T){
			"claim": m.claim, "renew": m.renew, "complete": m.complete, "verify": m.verify, "sweep": m.sweep, "": m.check,
		})
	})
}
