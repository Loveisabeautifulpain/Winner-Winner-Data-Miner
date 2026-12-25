// Package limiter keeps requests that share one API key within quota. It also
// defines the clock that every wait in the collector goes through.
package limiter

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Default quota for a development key.
const (
	DefaultRequests = 10
	DefaultWindow   = time.Minute
)

// Clock is the source of time and the only way to wait. Tests inject a fake
// one; it must be safe for concurrent use.
type Clock interface {
	Now() time.Time
	// Sleep returns nil after d, or ctx.Err() as soon as ctx is done. It
	// checks ctx even when d is zero or negative.
	Sleep(ctx context.Context, d time.Duration) error
}

// System is the real clock.
type System struct{}

func (System) Now() time.Time { return time.Now() }

func (System) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil || d <= 0 {
		return err
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Limiter allows a number of requests per sliding window, or fewer when the
// server reports a lower limit or an exhausted quota.
type Limiter struct {
	clock  Clock
	limit  int
	window time.Duration

	mu     sync.Mutex
	sent   []time.Time // granted requests, oldest first
	server int         // limit last reported by the server, 0 if none
	// lower holds the reported limits below the local one by the time they
	// expire. A higher limit in a late response does not lift them earlier.
	lower map[time.Time]int
	// caps holds the requests still allowed before each reset time the server
	// reported. All of them apply until they pass, because responses can arrive
	// out of order and nothing tells which one is the latest.
	caps map[time.Time]int
	// pending counts granted requests that Observe has not seen finish. lost
	// counts those that finished without a usable remaining count while others
	// were pending. A response may have been sent before the server counted
	// either kind, so both are taken off the remaining count it reports.
	pending, lost int
	blocked       time.Time // no request before this time
}

// New returns a limiter. Values <= 0 mean the defaults; a nil clock is the
// system clock.
func New(limit int, window time.Duration, clock Clock) *Limiter {
	if limit <= 0 {
		limit = DefaultRequests
	}
	if window <= 0 {
		window = DefaultWindow
	}
	if clock == nil {
		clock = System{}
	}
	return &Limiter{clock: clock, limit: limit, window: window, lower: map[time.Time]int{}, caps: map[time.Time]int{}}
}

// Wait blocks until one request may be sent and counts it. No lock is held
// while waiting. It returns ctx.Err() if ctx ends first. After a nil result,
// call Observe once when the request ends.
func (l *Limiter) Wait(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		delay := l.take()
		if delay <= 0 {
			return nil
		}
		if err := l.clock.Sleep(ctx, delay); err != nil {
			return err
		}
	}
}

// take counts a request and returns 0, or returns how long to wait.
func (l *Limiter) take() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.clock.Now()
	for len(l.sent) > 0 && now.Sub(l.sent[0]) >= l.window {
		l.sent = l.sent[1:]
	}
	limit := l.limit
	if l.server > 0 && l.server < limit {
		limit = l.server
	}
	// slot is how long until the window has room under a limit.
	slot := func(limit int) time.Duration {
		if len(l.sent) < limit {
			return 0
		}
		return l.sent[len(l.sent)-limit].Add(l.window).Sub(now)
	}
	delay := max(slot(limit), l.blocked.Sub(now))
	for expiry, limit := range l.lower {
		if !now.Before(expiry) {
			delete(l.lower, expiry)
		} else {
			delay = max(delay, min(slot(limit), expiry.Sub(now)))
		}
	}
	for reset, left := range l.caps {
		if !now.Before(reset) {
			delete(l.caps, reset)
		} else if left <= 0 {
			delay = max(delay, reset.Sub(now))
		}
	}
	if delay > 0 {
		return delay
	}
	for reset := range l.caps {
		l.caps[reset]--
	}
	l.sent = append(l.sent, now)
	l.pending++
	return 0
}

// Block holds every request until the given time. An earlier time than one
// already set has no effect.
func (l *Limiter) Block(until time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if until.After(l.blocked) {
		l.blocked = until
	}
}

// Observe ends one request granted by Wait and applies the X-RateLimit-*
// headers of its response; h is nil if there was none. Missing or malformed
// headers leave the local limit in charge. A reported limit applies at least
// until the reset in the same response, or for one window without a usable
// reset, and after that until another response reports a limit.
func (l *Limiter) Observe(h http.Header) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pending > 0 {
		l.pending--
	}
	uncounted := l.pending + l.lost
	if l.pending == 0 {
		l.lost = 0 // every later response is to a request sent after those
	}
	now := l.clock.Now()
	reset, hasReset := resetTime(h)
	if !hasReset || !reset.After(now) {
		reset, hasReset = now.Add(l.window), false
	}
	if reported, ok := number(h, "X-RateLimit-Limit"); ok && reported > 0 {
		l.server = int(min(reported, int64(l.limit)))
		if l.server < l.limit {
			limit := l.server
			if known, ok := l.lower[reset]; ok {
				limit = min(limit, known)
			}
			l.lower[reset] = limit
		}
	}
	remaining, ok := number(h, "X-RateLimit-Remaining")
	if !ok || remaining > 0 && !hasReset {
		if l.pending > 0 {
			l.lost++
		}
		return
	}
	left := int(min(remaining-int64(uncounted), int64(l.limit)))
	if known, ok := l.caps[reset]; ok {
		left = min(left, known)
	}
	l.caps[reset] = left
}

// RetryAt returns when a 429 response allows the next attempt: the later of
// Retry-After and X-RateLimit-Reset. Times in the past do not count. The
// result is zero if neither header is usable.
func RetryAt(h http.Header, now time.Time) time.Time {
	var at time.Time
	if seconds, ok := number(h, "Retry-After"); ok {
		at = now.Add(time.Duration(min(seconds, maxSeconds)) * time.Second)
	} else if date, err := http.ParseTime(h.Get("Retry-After")); err == nil && date.After(now) {
		at = date
	}
	if reset, ok := resetTime(h); ok && reset.After(now) && reset.After(at) {
		at = reset
	}
	return at
}

// maxSeconds keeps a delay within time.Duration.
const maxSeconds = 1 << 31

func resetTime(h http.Header) (time.Time, bool) {
	seconds, ok := number(h, "X-RateLimit-Reset")
	if !ok || seconds == 0 {
		return time.Time{}, false
	}
	return time.Unix(min(seconds, 1<<40), 0), true
}

// number reads a non-negative integer header.
func number(h http.Header, name string) (int64, bool) {
	n, err := strconv.ParseInt(strings.TrimSpace(h.Get(name)), 10, 64)
	return n, err == nil && n >= 0
}
