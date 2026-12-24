package task_test

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

func claimedBy(t testing.TB, station string, d time.Duration) *task.Task {
	t.Helper()
	tk := newPickTask()
	if err := tk.Claim(shared.StationId(station), shared.NewCapabilitySet("pick"), now, d); err != nil {
		t.Fatalf("claim: %v", err)
	}
	return tk
}

func TestReleaseLease_ReturnsAnActiveLeaseToThePool(t *testing.T) {
	tk := claimedBy(t, "s1", time.Minute)
	if err := tk.ReleaseLease("s1", now.Add(time.Second)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tk.Status() != task.Pending || tk.Lease() != nil {
		t.Fatalf("status=%s lease=%v, want Pending and no lease", tk.Status(), tk.Lease())
	}
	if !tk.IsAvailable(now.Add(time.Second)) {
		t.Fatal("a released task must be available again")
	}
	// at-most-once is intact: another station can claim, the first can no longer act on it.
	if err := tk.Claim("s2", shared.NewCapabilitySet("pick"), now.Add(2*time.Second), time.Minute); err != nil {
		t.Fatalf("second station claim: %v", err)
	}
	if err := tk.RenewLease("s1", now.Add(3*time.Second), time.Minute); !errors.Is(err, task.ErrNotOwner) {
		t.Fatalf("old holder renew: err = %v, want ErrNotOwner", err)
	}
}

func TestReleaseLease_LastInstantOfTheLeaseIsExpired(t *testing.T) {
	// expiry is inclusive, the boundary every other lease operation uses
	tk := claimedBy(t, "s1", time.Minute)
	if err := tk.ReleaseLease("s1", now.Add(time.Minute-time.Nanosecond)); err != nil {
		t.Fatalf("one instant before expiry: %v", err)
	}
	tk = claimedBy(t, "s1", time.Minute)
	if err := tk.ReleaseLease("s1", now.Add(time.Minute)); !errors.Is(err, task.ErrNotClaimed) {
		t.Fatalf("at expiry: err = %v, want ErrNotClaimed", err)
	}
}

func TestReleaseLease_ExpiredLeaseIsLeftToTheSweep(t *testing.T) {
	tk := claimedBy(t, "s1", time.Minute)
	err := tk.ReleaseLease("s1", now.Add(time.Hour))
	if !errors.Is(err, task.ErrNotClaimed) {
		t.Fatalf("err = %v, want ErrNotClaimed", err)
	}
	if tk.Status() != task.Claimed || tk.Lease() == nil {
		t.Fatal("a refused release must not mutate the task (the sweep frees it)")
	}
}

func TestReleaseLease_AnotherStationsLeaseIsRefused(t *testing.T) {
	tk := claimedBy(t, "s1", time.Minute)
	if err := tk.ReleaseLease("s2", now.Add(time.Second)); !errors.Is(err, task.ErrNotOwner) {
		t.Fatalf("err = %v, want ErrNotOwner", err)
	}
	if tk.Status() != task.Claimed || tk.Lease().StationId != "s1" {
		t.Fatal("a refused release must not mutate the task")
	}
}

func TestReleaseLease_PendingTaskHasNothingToRelease(t *testing.T) {
	if err := newPickTask().ReleaseLease("s1", now); !errors.Is(err, task.ErrNotClaimed) {
		t.Fatalf("err = %v, want ErrNotClaimed", err)
	}
}

func TestReleaseLease_CompletedTaskStaysCompleted(t *testing.T) {
	tk := task.New("q", task.Pack, needsCPT(), "o", shared.NewCapabilitySet("pack"), false, false)
	_ = tk.Claim("s1", shared.NewCapabilitySet("pack"), now, time.Minute)
	if err := tk.Complete("s1", now); err != nil {
		t.Fatal(err)
	}
	if err := tk.ReleaseLease("s1", now); !errors.Is(err, task.ErrAlreadyCompleted) {
		t.Fatalf("err = %v, want ErrAlreadyCompleted", err)
	}
	if tk.Status() != task.Completed {
		t.Fatal("a completed task stays completed")
	}
}

func TestReleaseLease_SecondReleaseIsIdempotentByState(t *testing.T) {
	tk := claimedBy(t, "s1", time.Minute)
	if err := tk.ReleaseLease("s1", now); err != nil {
		t.Fatal(err)
	}
	if err := tk.ReleaseLease("s1", now); !errors.Is(err, task.ErrNotClaimed) {
		t.Fatalf("err = %v, want ErrNotClaimed", err)
	}
}

// leaseModel is the oracle of one task's lease: who holds it and until when, as plain values.
type leaseModel struct {
	tk     *task.Task
	holder shared.StationId // "" = free
	expiry time.Time
}

func (m *leaseModel) live(clock time.Time) bool { return m.holder != "" && clock.Before(m.expiry) }

func (m *leaseModel) claim(t *rapid.T, s shared.StationId, clock time.Time) {
	live := m.live(clock)
	if err := m.tk.Claim(s, shared.NewCapabilitySet("pick"), clock, time.Minute); err == nil {
		if live {
			t.Fatal("a claim must fail while an active lease exists")
		}
		m.holder, m.expiry = s, clock.Add(time.Minute)
	}
}

func (m *leaseModel) renew(t *rapid.T, s shared.StationId, clock time.Time) {
	live := m.live(clock)
	if err := m.tk.RenewLease(s, clock, time.Minute); err == nil {
		if !live || m.holder != s {
			t.Fatalf("renew by %s succeeded with holder=%q live=%v", s, m.holder, live)
		}
		m.expiry = clock.Add(time.Minute)
	} else if m.holder != "" && !live {
		m.holder = ""
	}
}

func (m *leaseModel) release(t *rapid.T, s shared.StationId, clock time.Time) {
	live := m.live(clock)
	err := m.tk.ReleaseLease(s, clock)
	switch {
	case live && m.holder == s && err != nil:
		t.Fatalf("holder release failed: %v", err)
	case live && m.holder == s:
		m.holder = ""
	case err == nil:
		t.Fatalf("release by %s succeeded with holder=%q live=%v", s, m.holder, live)
	}
}

func (m *leaseModel) check(t *rapid.T) {
	if (m.tk.Status() == task.Claimed) != (m.tk.Lease() != nil) {
		t.Fatalf("status %s but lease %v", m.tk.Status(), m.tk.Lease())
	}
	if m.tk.Lease() != nil && m.tk.Lease().StationId != m.holder {
		t.Fatalf("lease holder %s, model holder %s", m.tk.Lease().StationId, m.holder)
	}
}

// Model property: whatever order Claim, RenewLease and ReleaseLease run in, the task is Claimed exactly
// when a lease exists, the lease holder is the last successful claimer, and a release by anyone but the
// holder, or of an expired lease, never changes the task.
func TestReleaseLease_ModelProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		m := &leaseModel{tk: newPickTask()}
		clock := now
		stations := []shared.StationId{"s1", "s2", "s3"}
		for range rapid.IntRange(1, 40).Draw(t, "steps") {
			clock = clock.Add(time.Duration(rapid.IntRange(0, 90).Draw(t, "advance")) * time.Second)
			s := rapid.SampledFrom(stations).Draw(t, "station")
			switch rapid.SampledFrom([]string{"claim", "renew", "release"}).Draw(t, "op") {
			case "claim":
				m.claim(t, s, clock)
			case "renew":
				m.renew(t, s, clock)
			case "release":
				m.release(t, s, clock)
			}
			m.check(t)
		}
	})
}
