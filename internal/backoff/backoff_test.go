package backoff

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefault_ReturnsSensibleValues(t *testing.T) {
	b := Default()
	assert.Equal(t, 100*time.Millisecond, b.InitialInterval)
	assert.Equal(t, 5*time.Second, b.MaxInterval)
	assert.Equal(t, 2.0, b.Multiplier)
	assert.Equal(t, 5, b.MaxAttempts)
	assert.InDelta(t, 0.2, b.JitterFactor, 0.0001)
}

func TestDelay_GrowsExponentially(t *testing.T) {
	b := &Exponential{
		InitialInterval: 10 * time.Millisecond,
		MaxInterval:     time.Hour,
		Multiplier:      2.0,
	}
	assert.Equal(t, 10*time.Millisecond, b.Delay(0))
	assert.Equal(t, 20*time.Millisecond, b.Delay(1))
	assert.Equal(t, 40*time.Millisecond, b.Delay(2))
	assert.Equal(t, 80*time.Millisecond, b.Delay(3))
}

func TestDelay_NegativeAttemptClamped(t *testing.T) {
	b := &Exponential{
		InitialInterval: 50 * time.Millisecond,
		MaxInterval:     time.Second,
		Multiplier:      2.0,
	}
	assert.Equal(t, 50*time.Millisecond, b.Delay(-5))
}

func TestDelay_CapsAtMaxInterval(t *testing.T) {
	b := &Exponential{
		InitialInterval: 100 * time.Millisecond,
		MaxInterval:     300 * time.Millisecond,
		Multiplier:      2.0,
	}
	// Delay should not go beyond the configured maximum.
	assert.Equal(t, 300*time.Millisecond, b.Delay(2))
	assert.Equal(t, 300*time.Millisecond, b.Delay(10))
}

func TestDelay_JitterStaysWithinBounds(t *testing.T) {
	b := &Exponential{
		InitialInterval: 100 * time.Millisecond,
		MaxInterval:     time.Second,
		Multiplier:      2.0,
		JitterFactor:    0.5,
	}
	for i := 0; i < 100; i++ {
		d := b.Delay(0)
		assert.GreaterOrEqual(t, d, 50*time.Millisecond)
		assert.LessOrEqual(t, d, 150*time.Millisecond)
	}
}

func TestRetry_SucceedsFirstTry(t *testing.T) {
	b := &Exponential{
		InitialInterval: time.Millisecond,
		MaxInterval:     time.Millisecond,
		Multiplier:      2.0,
		MaxAttempts:     3,
	}
	var calls int32
	err := b.Retry(context.Background(), func() error {
		atomic.AddInt32(&calls, 1)
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, int32(1), atomic.LoadInt32(&calls))
}

func TestRetry_SucceedsAfterTransientFailure(t *testing.T) {
	b := &Exponential{
		InitialInterval: time.Millisecond,
		MaxInterval:     time.Millisecond,
		Multiplier:      2.0,
		MaxAttempts:     5,
	}
	var calls int32
	err := b.Retry(context.Background(), func() error {
		n := atomic.AddInt32(&calls, 1)
		if n < 3 {
			return errors.New("boom")
		}
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, int32(3), atomic.LoadInt32(&calls))
}

func TestRetry_ReturnsLastErrorAfterMaxAttempts(t *testing.T) {
	b := &Exponential{
		InitialInterval: time.Millisecond,
		MaxInterval:     time.Millisecond,
		Multiplier:      2.0,
		MaxAttempts:     3,
	}
	sentinel := errors.New("nope")
	var calls int32
	err := b.Retry(context.Background(), func() error {
		atomic.AddInt32(&calls, 1)
		return sentinel
	})
	require.ErrorIs(t, err, sentinel)
	assert.Equal(t, int32(3), atomic.LoadInt32(&calls))
}

func TestRetry_ZeroAttemptsStillExecutesOnce(t *testing.T) {
	b := &Exponential{InitialInterval: time.Millisecond, MaxInterval: time.Millisecond, Multiplier: 2.0}
	var calls int32
	err := b.Retry(context.Background(), func() error {
		atomic.AddInt32(&calls, 1)
		return errors.New("x")
	})
	require.Error(t, err)
	assert.Equal(t, int32(1), atomic.LoadInt32(&calls))
}

func TestRetry_ContextCancelInterrupts(t *testing.T) {
	b := &Exponential{
		InitialInterval: 100 * time.Millisecond,
		MaxInterval:     time.Second,
		Multiplier:      2.0,
		MaxAttempts:     10,
	}
	ctx, cancel := context.WithCancel(context.Background())
	var calls int32
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	err := b.Retry(ctx, func() error {
		atomic.AddInt32(&calls, 1)
		return errors.New("fail")
	})
	require.ErrorIs(t, err, context.Canceled)
	assert.LessOrEqual(t, atomic.LoadInt32(&calls), int32(3))
}
