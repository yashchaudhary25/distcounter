// Package backoff provides a simple exponential backoff utility
// with optional jitter. It is mainly used to retry failed requests
// without overwhelming slow or unreachable peers.
package backoff

import (
	"context"
	"math"
	"math/rand"
	"sync"
	"time"
)

// Exponential defines the configuration for backoff behavior.
// Use Default() or initialize it with proper values before use.
type Exponential struct {
	InitialInterval time.Duration
	MaxInterval     time.Duration
	Multiplier      float64
	MaxAttempts     int
	// JitterFactor adds randomness to delay. Example: 0.2 means +/-20%.
	JitterFactor float64

	mu  sync.Mutex
	rng *rand.Rand
}

// Default returns a commonly used backoff configuration.
func Default() *Exponential {
	return &Exponential{
		InitialInterval: 100 * time.Millisecond,
		MaxInterval:     5 * time.Second,
		Multiplier:      2.0,
		MaxAttempts:     5,
		JitterFactor:    0.2,
	}
}

// Delay calculates the wait time for a given retry attempt.
func (e *Exponential) Delay(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	raw := float64(e.InitialInterval) * math.Pow(e.Multiplier, float64(attempt))
	if e.MaxInterval > 0 && raw > float64(e.MaxInterval) {
		raw = float64(e.MaxInterval)
	}
	if e.JitterFactor > 0 {
		raw += raw * e.JitterFactor * (2*e.random() - 1)
	}
	if raw < 0 {
		raw = 0
	}
	return time.Duration(raw)
}

func (e *Exponential) random() float64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.rng == nil {
		e.rng = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	return e.rng.Float64()
}

// Retry runs the given function and retries on failure using backoff.
// It stops when the function succeeds, max attempts are reached,
// or the context is cancelled.
func (e *Exponential) Retry(ctx context.Context, fn func() error) error {
	attempts := e.MaxAttempts
	if attempts <= 0 {
		attempts = 1
	}
	var err error
	for attempt := 0; attempt < attempts; attempt++ {
		if err = fn(); err == nil {
			return nil
		}
		if attempt == attempts-1 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(e.Delay(attempt)):
		}
	}
	return err
}
