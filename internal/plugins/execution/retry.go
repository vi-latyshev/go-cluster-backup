package execution

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"time"

	pluginerrors "github.com/vi-latyshev/go-cluster-backup/internal/plugins/errors"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/human"
)

// Options is the typed operation policy an assembly projects from configuration:
// plugins make one attempt per call, and every wait and attempt count comes from
// here. An error that carries no class takes Unclassified, and a nil Log
// disables the retry event.
type Options struct {
	Attempts      int
	Initial       time.Duration
	Max           time.Duration
	Jitter        float64
	MaxRetryAfter time.Duration
	Unclassified  pluginerrors.Class
	Log           *slog.Logger
}

// backoff returns the wait after a failed attempt (1-based), doubling from the
// initial delay up to the cap without overflowing, with the configured jitter
// fraction.
func (o Options) backoff(attempt int) time.Duration {
	d := o.Initial
	for i := 1; i < attempt && d < o.Max; i++ {
		if d > o.Max/2 {
			d = o.Max
			break
		}
		d *= 2
	}
	if o.Jitter > 0 {
		d = jitteredBackoff(d, o.Jitter, rand.Float64())
	}
	return d
}

// jitteredBackoff applies symmetric jitter in [-jitter, +jitter] saturating at
// math.MaxInt64.
func jitteredBackoff(d time.Duration, jitter, sample float64) time.Duration {
	scaled := float64(d) * (1 + jitter*(2*sample-1))
	if scaled >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return time.Duration(scaled)
}

// addUpwardJitter adds upward jitter in [0, jitter*after] saturating at
// math.MaxInt64.
func addUpwardJitter(after time.Duration, jitter, sample float64) time.Duration {
	extra := float64(after) * jitter * sample
	if extra >= float64(math.MaxInt64-after) {
		return math.MaxInt64
	}
	return after + time.Duration(extra)
}

// fitsDeadline reports whether waiting after (plus bound when positive)
// finishes before left (or within left when bound is positive) without
// overflowing.
func fitsDeadline(left, after, bound time.Duration) bool {
	if bound <= 0 {
		return left > after
	}
	return left >= bound && left-bound >= after
}

// logRetrySkipped emits a WARN retry.skipped event when log is non-nil.
func logRetrySkipped(log *slog.Logger, what string, attempt int, wait time.Duration, extra human.Attr) {
	if log == nil {
		return
	}
	log.Warn("retry.skipped", slog.Any("event", human.Warning("retry.skipped",
		human.Text("what", what), human.Count("attempt", int64(attempt)),
		human.Duration("wait", wait), extra)))
}

// Attempt runs fn until it succeeds, the error is permanent, or attempts run
// out. Cancellation is terminal: nothing is retried after the context ends.
func Attempt[T any](ctx context.Context, o Options, what string, fn func(ctx context.Context, attempt int) (T, error)) (T, error) {
	return attempt(ctx, o, what, -1, fn)
}

// AttemptWithin is Attempt for a caller with a deadline it must not run past,
// such as the finished notification's window: a retry starts only while its
// wait plus bound — the upper bound of one call — still ends before the
// context's deadline. When the next retry no longer fits, the wait is skipped
// and the last attempt's error is returned at once. A bound <= 0 checks the
// wait alone (left > after), leaving strictly positive time for the retry.
func AttemptWithin[T any](ctx context.Context, o Options, what string, bound time.Duration, fn func(ctx context.Context, attempt int) (T, error)) (T, error) {
	return attempt(ctx, o, what, bound, fn)
}

// attempt is the one retry loop both entry points share: bound <= 0 checks the
// wait alone (left > after); a positive bound requires wait + bound <= left.
func attempt[T any](ctx context.Context, o Options, what string, bound time.Duration, fn func(ctx context.Context, attempt int) (T, error)) (T, error) {
	var zero T
	for n := 1; ; n++ {
		v, err := fn(ctx, n)
		if err == nil {
			return v, nil
		}
		if ctx.Err() != nil {
			return zero, err
		}
		class, after := pluginerrors.ClassOf(err)
		if class == "" {
			class = o.Unclassified
		}
		if class == pluginerrors.ClassPermanent || class == pluginerrors.ClassNotFound {
			return zero, err
		}
		if n >= o.Attempts {
			return zero, err
		}
		if after > 0 {
			// A service's own RetryAfter hint is a floor, never the whole wait:
			// the configured jitter scatters it upward so parallel retries
			// against one throttled service do not return in lockstep. It is
			// never shortened below the hint.
			if o.MaxRetryAfter > 0 && after > o.MaxRetryAfter {
				logRetrySkipped(o.Log, what, n, after, human.Duration("max", o.MaxRetryAfter))
				return zero, err
			}
			if o.Jitter > 0 {
				after = addUpwardJitter(after, o.Jitter, rand.Float64())
			}
		} else {
			after = o.backoff(n)
		}
		// The fit check comes before the wait is announced or slept: a retry
		// whose wait (plus bound when positive) would reach or cross the
		// caller's deadline is not started.
		if dl, ok := ctx.Deadline(); ok {
			if left := time.Until(dl); !fitsDeadline(left, after, bound) {
				logRetrySkipped(o.Log, what, n, after, human.Duration("left", left))
				return zero, err
			}
		}
		if o.Log != nil {
			// A retry is part of the story the log tells, not a debug detail:
			// what is being retried, which attempt, how long the wait is and
			// why the previous attempt failed.
			o.Log.Info("retry", slog.Any("event", human.New("retry",
				human.Text("what", what), human.Count("attempt", int64(n)),
				human.Duration("wait", after), human.Text("reason", err.Error()))))
		}
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-time.After(after):
		}
	}
}

// AttemptErr is Attempt for a call with no value: the error is the whole result.
func AttemptErr(ctx context.Context, o Options, what string, fn func(ctx context.Context, attempt int) error) error {
	_, err := Attempt(ctx, o, what, func(ctx context.Context, attempt int) (struct{}, error) {
		return struct{}{}, fn(ctx, attempt)
	})
	return err
}

// SafeCall runs fn recovering a plugin panic into a permanent error: a crashing
// plugin fails its step, never the process, and the steps after it still run.
func SafeCall(fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = pluginerrors.Permanent(fmt.Errorf("plugin panic: %v", r))
		}
	}()
	return fn()
}

// SafeValue is SafeCall for a value-returning plugin call.
func SafeValue[T any](fn func() (T, error)) (v T, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = pluginerrors.Permanent(fmt.Errorf("plugin panic: %v", r))
		}
	}()
	return fn()
}
