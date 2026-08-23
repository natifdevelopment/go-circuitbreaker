// Package circuitbreaker provides a simple circuit breaker for HTTP clients.
//
// Design:
//   - Closed (normal): all requests go through. Failures increment counter.
//   - Open (tripped): requests short-circuit immediately (no HTTP call).
//     Caller falls back to alternative (e.g., direct DB read).
//   - Half-open (probing): after cooldown, one request is allowed through.
//     If it succeeds → closed. If it fails → open again.
//
// This is used by pkg/auth and pkg/approval clients to avoid wasting
// latency on dead APIs. When the circuit is open, callers immediately
// fall back to direct DB reads or local logic.
package circuitbreaker

import (
	"sync"
	"time"
)

// State represents the circuit breaker state.
type State int

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

// Config controls circuit breaker behavior.
type Config struct {
	// MaxFailures is the consecutive failures before tripping.
	// Default: 5
	MaxFailures int
	// Cooldown is how long to stay open before probing.
	// Default: 30 seconds
	Cooldown time.Duration
	// HalfOpenMaxCalls is how many probes to allow in half-open state.
	// Default: 1
	HalfOpenMaxCalls int
}

// StateChangeCallback is called when the circuit breaker changes state.
// This allows external systems (e.g., Prometheus metrics) to observe
// state changes without the circuit breaker importing them directly.
type StateChangeCallback func(oldState, newState State)

// DefaultConfig returns sensible defaults for internal service calls.
func DefaultConfig() Config {
	return Config{
		MaxFailures:      5,
		Cooldown:         30 * time.Second,
		HalfOpenMaxCalls: 1,
	}
}

// CircuitBreaker is a thread-safe circuit breaker.
type CircuitBreaker struct {
	mu               sync.Mutex
	config           Config
	state            State
	consecutiveFails int
	openedAt         time.Time
	halfOpenInflight int
	onStateChange    StateChangeCallback
}

// New creates a circuit breaker with the given config.
func New(config Config) *CircuitBreaker {
	return &CircuitBreaker{
		config: config,
		state:  StateClosed,
	}
}

// OnStateChange registers a callback that is called when the circuit
// breaker transitions between states (closed → open, open → half-open, etc.).
func (cb *CircuitBreaker) OnStateChange(callback StateChangeCallback) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.onStateChange = callback
}

// AllowRequest returns true if a request should be allowed through.
// In half-open state, only a limited number of probes are allowed.
// In open state, all requests are rejected.
func (cb *CircuitBreaker) AllowRequest() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case StateClosed:
		return true
	case StateOpen:
		if time.Since(cb.openedAt) >= cb.config.Cooldown {
			old := cb.state
			cb.state = StateHalfOpen
			cb.halfOpenInflight = 0
			if cb.onStateChange != nil {
				cb.onStateChange(old, StateHalfOpen)
			}
		} else {
			return false
		}
		fallthrough
	case StateHalfOpen:
		if cb.halfOpenInflight < cb.config.HalfOpenMaxCalls {
			cb.halfOpenInflight++
			return true
		}
		return false
	default:
		return true
	}
}

// RecordSuccess marks a request as successful.
// In half-open state, this closes the circuit.
func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	old := cb.state
	cb.consecutiveFails = 0
	cb.state = StateClosed
	cb.halfOpenInflight = 0
	if cb.onStateChange != nil && old != StateClosed {
		cb.onStateChange(old, StateClosed)
	}
}

// RecordFailure marks a request as failed.
// After MaxFailures consecutive failures, the circuit trips to open.
func (cb *CircuitBreaker) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.consecutiveFails++
	if cb.state == StateHalfOpen {
		// Probe failed — back to open
		cb.tripOpen()
		return
	}
	if cb.consecutiveFails >= cb.config.MaxFailures {
		cb.tripOpen()
	}
}

// State returns the current state (for observability/metrics).
func (cb *CircuitBreaker) State() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}

// tripOpen switches to open state. Caller must hold the lock.
func (cb *CircuitBreaker) tripOpen() {
	old := cb.state
	cb.state = StateOpen
	cb.openedAt = time.Now()
	cb.halfOpenInflight = 0
	if cb.onStateChange != nil && old != StateOpen {
		cb.onStateChange(old, StateOpen)
	}
}
