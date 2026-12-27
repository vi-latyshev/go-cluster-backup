package pluginerrors

import (
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Class is a serialisable error-class marker: it survives JSON and a future
// out-of-process bridge, unlike a private Go error type.
type Class string

const (
	ClassPermanent Class = "permanent"
	ClassTransient Class = "transient"
	// ClassNotFound means "definitely absent" — distinct from "do not know",
	// which is ClassTransient.
	ClassNotFound Class = "not_found"
)

type classified struct {
	err   error
	class Class
	after time.Duration
}

func (c *classified) Error() string { return c.err.Error() }
func (c *classified) Unwrap() error { return c.err }

func wrap(err error, class Class, after time.Duration) error {
	if err == nil {
		return nil
	}
	return &classified{err: err, class: class, after: after}
}

// Permanent marks an error not worth retrying: config, auth, quota, not found.
func Permanent(err error) error { return wrap(err, ClassPermanent, 0) }

// Transient marks an error worth retrying with backoff.
func Transient(err error) error { return wrap(err, ClassTransient, 0) }

// NotFound marks an error that means "definitely absent". A call that cannot
// tell absence from any other failure must NOT return NotFound.
func NotFound(err error) error { return wrap(err, ClassNotFound, 0) }

// RetryAfter is Transient with a delay hint execution honours verbatim.
// Negative delays are clamped to zero.
func RetryAfter(err error, d time.Duration) error {
	return wrap(err, ClassTransient, max(d, 0))
}

// ParseRetryAfter parses an RFC 9110 Retry-After value as non-negative delay
// seconds or a future HTTP-date. Invalid, past, or non-positive values return 0.
func ParseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(v, 10, 64); err == nil || errors.Is(err, strconv.ErrRange) {
		if secs <= 0 {
			return 0
		}
		if secs > math.MaxInt64/int64(time.Second) {
			return time.Duration(math.MaxInt64)
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

// ClassOf reports the outermost class marker and its delay hint; "" (with a zero
// delay) means the error is unclassified, and the execution config decides what
// an unclassified error means.
func ClassOf(err error) (Class, time.Duration) {
	if c, ok := errors.AsType[*classified](err); ok {
		return c.class, c.after
	}
	return "", 0
}
