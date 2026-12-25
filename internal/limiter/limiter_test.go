package limiter

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"
)

var epoch = time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)

// fakeClock moves only when something sleeps.
type fakeClock struct {
	mu    sync.Mutex
	now   time.Time
	slept []time.Duration
	hook  func() // runs before each sleep
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if c.hook != nil {
		c.hook()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if d > 0 {
		c.now = c.now.Add(d)
		c.slept = append(c.slept, d)
	}
	return nil
}

func (c *fakeClock) elapsed() time.Duration { return c.Now().Sub(epoch) }

func headers(pairs ...string) http.Header {
	h := http.Header{}
	for i := 0; i+1 < len(pairs); i += 2 {
		h.Set(pairs[i], pairs[i+1])
	}
	return h
}

func unix(d time.Duration) string { return strconv.FormatInt(epoch.Add(d).Unix(), 10) }

func take(t *testing.T, l *Limiter, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := l.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSlidingWindow(t *testing.T) {
	clock := &fakeClock{now: epoch}
	l := New(0, 0, clock)
	take(t, l, 5)
	if err := clock.Sleep(context.Background(), 30*time.Second); err != nil {
		t.Fatal(err)
	}
	take(t, l, 5)
	if got := clock.elapsed(); got != 30*time.Second {
		t.Fatalf("first 10 requests ended at %v, want 30s", got)
	}
	take(t, l, 5) // the first five leave the window at 60s
	if got := clock.elapsed(); got != 60*time.Second {
		t.Errorf("request 15 at %v, want 60s", got)
	}
	take(t, l, 1) // the second five leave at 90s
	if got := clock.elapsed(); got != 90*time.Second {
		t.Errorf("request 16 at %v, want 90s", got)
	}
}

func TestObserve(t *testing.T) {
	const limit, remaining, reset = "X-RateLimit-Limit", "X-RateLimit-Remaining", "X-RateLimit-Reset"
	for name, tt := range map[string]struct {
		header http.Header
		before int // requests that pass without waiting after the response
		next   time.Duration
	}{
		"no headers":              {headers(), 9, time.Minute},
		"server limit lower":      {headers(limit, "4"), 3, time.Minute},
		"server limit higher":     {headers(limit, "50"), 9, time.Minute},
		"exhausted":               {headers(remaining, "0", reset, unix(20*time.Second)), 0, 20 * time.Second},
		"exhausted without reset": {headers(remaining, "0"), 0, time.Minute},
		"two left":                {headers(remaining, "2", reset, unix(20*time.Second)), 2, 20 * time.Second},
		"stale reset":             {headers(remaining, "5", reset, unix(-time.Second)), 9, time.Minute},
		"malformed":               {headers(limit, "x", remaining, "-1", reset, "soon"), 9, time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			clock := &fakeClock{now: epoch}
			l := New(10, time.Minute, clock)
			take(t, l, 1)
			l.Observe(tt.header)
			take(t, l, tt.before)
			if got := clock.elapsed(); got != 0 {
				t.Fatalf("waited %v within quota", got)
			}
			take(t, l, 1)
			if got := clock.elapsed(); got != tt.next {
				t.Errorf("next request at %v, want %v", got, tt.next)
			}
		})
	}
}

func TestObserveOutOfOrder(t *testing.T) {
	clock := &fakeClock{now: epoch}
	l := New(10, time.Minute, clock)
	reset := unix(20 * time.Second)
	l.Observe(headers("X-RateLimit-Remaining", "0", "X-RateLimit-Reset", reset))
	l.Observe(headers("X-RateLimit-Remaining", "3", "X-RateLimit-Reset", reset))
	take(t, l, 1)
	if got := clock.elapsed(); got != 20*time.Second {
		t.Errorf("request at %v, want 20s", got)
	}
}

// Every reported limit holds until its own reset, in whatever order the
// responses arrive.
func TestObserveOverlappingResets(t *testing.T) {
	type response struct {
		remaining string
		reset     time.Duration
	}
	exhausted, late := response{"0", 60 * time.Second}, response{"3", 20 * time.Second}
	for name, tt := range map[string]struct {
		responses []response
		want      []time.Duration // when each request is sent
	}{
		"late response, earlier reset": {[]response{exhausted, late}, []time.Duration{60 * time.Second}},
		"in order":                     {[]response{late, exhausted}, []time.Duration{60 * time.Second}},
		"later reset does not reopen":  {[]response{{"0", 20 * time.Second}, {"1", 60 * time.Second}}, []time.Duration{20 * time.Second, 60 * time.Second}},
		"both count down":              {[]response{{"2", 60 * time.Second}, {"1", 20 * time.Second}}, []time.Duration{0, 20 * time.Second, 60 * time.Second}},
	} {
		t.Run(name, func(t *testing.T) {
			clock := &fakeClock{now: epoch}
			l := New(10, time.Minute, clock)
			for _, r := range tt.responses {
				l.Observe(headers("X-RateLimit-Remaining", r.remaining, "X-RateLimit-Reset", unix(r.reset)))
			}
			for i, want := range tt.want {
				take(t, l, 1)
				if got := clock.elapsed(); got != want {
					t.Errorf("request %d at %v, want %v", i+1, got, want)
				}
			}
			if len(l.caps) > len(tt.responses) {
				t.Errorf("%d limits kept", len(l.caps))
			}
		})
	}
}

// C003-05: a late response with a higher limit must not lift a lower one that
// still applies, and the lower one must end on time.
func TestObserveLowerLimitHolds(t *testing.T) {
	limit := func(n string, reset time.Duration) http.Header {
		h := headers("X-RateLimit-Limit", n)
		if reset > 0 {
			h.Set("X-RateLimit-Reset", unix(reset))
		}
		return h
	}
	type step struct {
		requests int
		at       time.Duration // when all of them are sent
	}
	for name, tt := range map[string]struct {
		first, second http.Header
		between       time.Duration // from the first response to the second
		want          []step        // after two requests at 0s
	}{
		"late higher limit":         {limit("2", 0), limit("10", 0), 0, []step{{10, 60 * time.Second}, {1, 120 * time.Second}}},
		"much later higher limit":   {limit("2", 0), limit("10", 0), 10 * time.Second, []step{{10, 60 * time.Second}, {1, 120 * time.Second}}},
		"ends at reset":             {limit("2", 20*time.Second), limit("10", 0), 0, []step{{8, 20 * time.Second}, {2, 60 * time.Second}}},
		"reset after the window":    {limit("2", 90*time.Second), limit("10", 0), 0, []step{{2, 60 * time.Second}, {8, 90 * time.Second}}},
		"higher limit, other reset": {limit("2", 0), limit("10", 20*time.Second), 0, []step{{10, 60 * time.Second}}},
		"same reset":                {limit("2", 20*time.Second), limit("5", 20*time.Second), 0, []step{{3, 20 * time.Second}, {2, 60 * time.Second}}},
		"lower limit last":          {limit("10", 0), limit("2", 0), 0, []step{{2, 60 * time.Second}, {2, 120 * time.Second}}},
	} {
		t.Run(name, func(t *testing.T) {
			clock := &fakeClock{now: epoch}
			l := New(10, time.Minute, clock)
			take(t, l, 2)
			l.Observe(tt.first)
			if err := clock.Sleep(context.Background(), tt.between); err != nil {
				t.Fatal(err)
			}
			l.Observe(tt.second)
			for _, s := range tt.want {
				for i := 0; i < s.requests; i++ {
					take(t, l, 1)
					if got := clock.elapsed(); got != s.at {
						t.Fatalf("request %d of %d at %v, want %v", i+1, s.requests, got, s.at)
					}
				}
			}
		})
	}
}

// C003-07: a remaining count may not include requests still on their way.
func TestObservePendingRequests(t *testing.T) {
	left := func(remaining string) http.Header {
		return headers("X-RateLimit-Remaining", remaining, "X-RateLimit-Reset", unix(30*time.Second))
	}
	for name, tt := range map[string]struct {
		granted   int
		responses []http.Header
		free      int // requests that then pass before the reset
	}{
		"last one is pending":      {2, []http.Header{left("1")}, 0},
		"more pending than left":   {4, []http.Header{left("1")}, 0},
		"some left":                {2, []http.Header{left("3")}, 2},
		"none pending":             {2, []http.Header{left("2"), left("1")}, 1},
		"late response, more left": {2, []http.Header{left("0"), left("1")}, 0},
		"other failed first":       {2, []http.Header{nil, left("1")}, 0},
		"other had no headers":     {2, []http.Header{headers(), left("1")}, 0},
		"other failed later":       {2, []http.Header{left("1"), nil}, 0},
		"plenty left":              {2, []http.Header{left("50")}, 8},
	} {
		t.Run(name, func(t *testing.T) {
			clock := &fakeClock{now: epoch}
			l := New(10, time.Minute, clock)
			take(t, l, tt.granted)
			for _, h := range tt.responses {
				l.Observe(h)
			}
			take(t, l, tt.free)
			if got := clock.elapsed(); got != 0 {
				t.Fatalf("waited %v within quota", got)
			}
			want := 30 * time.Second
			if tt.granted+tt.free == 10 {
				want = time.Minute // the local window is full
			}
			take(t, l, 1)
			if got := clock.elapsed(); got != want {
				t.Errorf("next request at %v, want %v", got, want)
			}
		})
	}
}

// A failed request stops counting once nothing it overlapped is pending.
func TestLostRequestsAreForgotten(t *testing.T) {
	clock := &fakeClock{now: epoch}
	l := New(10, time.Minute, clock)
	take(t, l, 2)
	l.Observe(nil)
	l.Observe(nil)
	take(t, l, 1)
	l.Observe(headers("X-RateLimit-Remaining", "1", "X-RateLimit-Reset", unix(30*time.Second)))
	take(t, l, 1)
	if got := clock.elapsed(); got != 0 {
		t.Errorf("waited %v for requests that ended earlier", got)
	}
}

func TestBlock(t *testing.T) {
	clock := &fakeClock{now: epoch}
	l := New(10, time.Minute, clock)
	l.Block(epoch.Add(30 * time.Second))
	l.Block(epoch.Add(10 * time.Second)) // does not shorten the first
	take(t, l, 2)
	if got := clock.elapsed(); got != 30*time.Second {
		t.Errorf("requests at %v, want 30s", got)
	}
}

func TestWaitCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	clock := &fakeClock{now: epoch, hook: cancel}
	l := New(1, time.Minute, clock)
	take(t, l, 1)
	if err := l.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v", err)
	}
	if clock.elapsed() != 0 {
		t.Error("slept after cancel")
	}
}

func TestConcurrentWaitKeepsLimit(t *testing.T) {
	clock := &fakeClock{now: epoch}
	l := New(5, time.Minute, clock)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := l.Wait(context.Background()); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	// 20 requests at 5 per minute need at least three full windows.
	if got := clock.elapsed(); got < 3*time.Minute {
		t.Errorf("20 requests in %v", got)
	}
}

func TestRetryAt(t *testing.T) {
	const after, reset = "Retry-After", "X-RateLimit-Reset"
	date := func(d time.Duration) string { return epoch.Add(d).Format(http.TimeFormat) }
	for name, tt := range map[string]struct {
		header http.Header
		want   time.Time
	}{
		"none":              {headers(), time.Time{}},
		"seconds":           {headers(after, "7"), epoch.Add(7 * time.Second)},
		"zero":              {headers(after, "0"), epoch},
		"date":              {headers(after, date(9*time.Second)), epoch.Add(9 * time.Second)},
		"past date":         {headers(after, date(-time.Second)), time.Time{}},
		"negative":          {headers(after, "-5"), time.Time{}},
		"malformed":         {headers(after, "soon", reset, "later"), time.Time{}},
		"reset":             {headers(reset, unix(30*time.Second)), epoch.Add(30 * time.Second)},
		"past reset":        {headers(reset, unix(-time.Second)), time.Time{}},
		"reset is later":    {headers(after, "5", reset, unix(30*time.Second)), epoch.Add(30 * time.Second)},
		"retry is later":    {headers(after, "45", reset, unix(30*time.Second)), epoch.Add(45 * time.Second)},
		"huge stays finite": {headers(after, "9223372036854775807"), epoch.Add(maxSeconds * time.Second)},
	} {
		if got := RetryAt(tt.header, epoch); !got.Equal(tt.want) {
			t.Errorf("%s: %v, want %v", name, got, tt.want)
		}
	}
}

func TestSystemSleep(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	if err := (System{}).Sleep(ctx, 0); err != nil {
		t.Error(err)
	}
	time.AfterFunc(time.Millisecond, cancel)
	if err := (System{}).Sleep(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v", err)
	}
}
