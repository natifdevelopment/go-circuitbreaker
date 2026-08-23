package circuitbreaker

import (
	"testing"
	"time"
)

func TestCircuitBreaker_ClosedState(t *testing.T) {
	cb := New(DefaultConfig())
	if cb.State() != StateClosed {
		t.Fatal("expected closed state initially")
	}
	if !cb.AllowRequest() {
		t.Fatal("should allow requests when closed")
	}
}

func TestCircuitBreaker_TripsAfterMaxFailures(t *testing.T) {
	cb := New(Config{
		MaxFailures:      3,
		Cooldown:         100 * time.Millisecond,
		HalfOpenMaxCalls: 1,
	})

	// 3 failures should trip
	cb.RecordFailure()
	cb.RecordFailure()
	if cb.State() != StateClosed {
		t.Fatal("should still be closed after 2 failures")
	}
	cb.RecordFailure()
	if cb.State() != StateOpen {
		t.Fatal("should be open after 3 failures")
	}
}

func TestCircuitBreaker_OpenRejectsRequests(t *testing.T) {
	cb := New(Config{
		MaxFailures:      1,
		Cooldown:         100 * time.Millisecond,
		HalfOpenMaxCalls: 1,
	})
	cb.RecordFailure()

	if cb.State() != StateOpen {
		t.Fatal("expected open state")
	}
	if cb.AllowRequest() {
		t.Fatal("should reject requests when open")
	}
}

func TestCircuitBreaker_HalfOpenAfterCooldown(t *testing.T) {
	cb := New(Config{
		MaxFailures:      1,
		Cooldown:         50 * time.Millisecond,
		HalfOpenMaxCalls: 1,
	})
	cb.RecordFailure()
	if cb.State() != StateOpen {
		t.Fatal("expected open state")
	}

	time.Sleep(60 * time.Millisecond)

	// Should allow one probe
	if !cb.AllowRequest() {
		t.Fatal("should allow probe after cooldown")
	}
	// Second probe should be rejected
	if cb.AllowRequest() {
		t.Fatal("should reject second probe in half-open")
	}
}

func TestCircuitBreaker_HalfOpenSuccessClosesCircuit(t *testing.T) {
	cb := New(Config{
		MaxFailures:      1,
		Cooldown:         50 * time.Millisecond,
		HalfOpenMaxCalls: 1,
	})
	cb.RecordFailure()
	time.Sleep(60 * time.Millisecond)

	cb.AllowRequest() // probe
	cb.RecordSuccess()

	if cb.State() != StateClosed {
		t.Fatal("should be closed after successful probe")
	}
	if !cb.AllowRequest() {
		t.Fatal("should allow requests when closed")
	}
}

func TestCircuitBreaker_HalfOpenFailureReopensCircuit(t *testing.T) {
	cb := New(Config{
		MaxFailures:      1,
		Cooldown:         50 * time.Millisecond,
		HalfOpenMaxCalls: 1,
	})
	cb.RecordFailure()
	time.Sleep(60 * time.Millisecond)

	cb.AllowRequest() // probe
	cb.RecordFailure()

	if cb.State() != StateOpen {
		t.Fatal("should be open after failed probe")
	}
}

func TestCircuitBreaker_SuccessResetsCounter(t *testing.T) {
	cb := New(Config{
		MaxFailures:      3,
		Cooldown:         100 * time.Millisecond,
		HalfOpenMaxCalls: 1,
	})
	cb.RecordFailure()
	cb.RecordFailure()
	cb.RecordSuccess() // resets counter
	cb.RecordFailure()
	cb.RecordFailure()
	if cb.State() != StateClosed {
		t.Fatal("should still be closed — counter was reset")
	}
}
