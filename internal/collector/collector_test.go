package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

var epoch = time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)

// fakeClock moves only when something sleeps.
type fakeClock struct {
	mu   sync.Mutex
	now  time.Time
	hook func() // runs before each sleep
}

func newClock() *fakeClock { return &fakeClock{now: epoch} }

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
	}
	return nil
}

func matchBody(id, mapName string) string {
	return fmt.Sprintf(`{"data":{"type":"match","id":%q,"attributes":{"mapName":%q},"relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/%s?sig=SECRET"}}]}`, id, mapName, id)
}

func telemetryBody(id, note string) string {
	return fmt.Sprintf(`[{"_T":"LogMatchStart","match":%q,"note":%q}]`, id, note)
}

func respond(status int, body string, headers ...string) *http.Response {
	h := http.Header{}
	for i := 0; i+1 < len(headers); i += 2 {
		h.Set(headers[i], headers[i+1])
	}
	return &http.Response{StatusCode: status, Header: h, ContentLength: -1, Body: io.NopCloser(strings.NewReader(body))}
}

// upstream serves every match. answer may override the nth request, counting
// from 1, for a kind and match ID; returning nil, nil keeps the default.
type upstream struct {
	version string
	answer  func(kind, id string, n int) (*http.Response, error)

	mu   sync.Mutex
	gets map[string]int // by "kind id"
}

func (u *upstream) RoundTrip(req *http.Request) (*http.Response, error) {
	kind, body := storage.Telemetry, telemetryBody
	if req.URL.Host == "api.pubg.com" {
		kind, body = storage.Matches, matchBody
	}
	id := req.URL.Path[strings.LastIndex(req.URL.Path, "/")+1:]
	u.mu.Lock()
	if u.gets == nil {
		u.gets = map[string]int{}
	}
	u.gets[kind+" "+id]++
	n := u.gets[kind+" "+id]
	u.mu.Unlock()
	if u.answer != nil {
		if resp, err := u.answer(kind, id, n); resp != nil || err != nil {
			return resp, err
		}
	}
	return respond(http.StatusOK, body(id, u.version)), nil
}

func (u *upstream) count(kind, id string) int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.gets[kind+" "+id]
}

func (u *upstream) total() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	sum := 0
	for _, n := range u.gets {
		sum += n
	}
	return sum
}

func ids(list ...string) []discovery.Record {
	return discovery.BuildRecords("steam", discovery.SourceIDsFile, list, epoch)
}

func options(u *upstream, clock *fakeClock) Options {
	return Options{Transport: u, Clock: clock, Jitter: func() time.Duration { return 100 * time.Millisecond }, Version: "test"}
}

func wantCounts(t *testing.T, s Summary, complete, skipped, failed, pending int) {
	t.Helper()
	if s.Complete != complete || s.Skipped != skipped || s.Failed != failed || s.Pending != pending {
		t.Errorf("complete %d, skipped %d, failed %d, pending %d; want %d, %d, %d, %d",
			s.Complete, s.Skipped, s.Failed, s.Pending, complete, skipped, failed, pending)
	}
	if s.Attempted != s.Complete+s.Failed || s.UniqueIDs != s.Attempted+s.Skipped+s.Pending {
		t.Errorf("summary is not balanced: %+v", s)
	}
}

// wantStored checks that both run files say what Run returned.
func wantStored(t *testing.T, data, runID string, report Report) {
	t.Helper()
	raw, err := os.ReadFile(SummaryPath(data, runID))
	if err != nil {
		t.Fatal(err)
	}
	var s Summary
	if err := json.Unmarshal(raw, &s); err != nil || !reflect.DeepEqual(s, report.Summary) {
		t.Errorf("stored summary %+v (%v), returned %+v", s, err, report.Summary)
	}
	lines, err := os.ReadFile(pubg.ResultsPath(data, runID))
	if err != nil {
		t.Fatal(err)
	}
	var results []pubg.Result
	for dec := json.NewDecoder(bytes.NewReader(lines)); dec.More(); {
		var r pubg.Result
		if err := dec.Decode(&r); err != nil {
			t.Fatal(err)
		}
		results = append(results, r)
	}
	if !reflect.DeepEqual(results, report.Results) {
		t.Errorf("stored results %+v, returned %+v", results, report.Results)
	}
	if strings.Contains(string(raw)+string(lines), "SECRET") {
		t.Error("signed URL leaked")
	}
}

// wantPair checks the files of a pair and its manifest.
func wantPair(t *testing.T, data, id, match, telemetry string) {
	t.Helper()
	s := storage.New(data)
	m, ok := s.Manifest("steam", id)
	if !ok || m.Match() != storage.DigestOf([]byte(match)) || m.Telemetry() != storage.DigestOf([]byte(telemetry)) {
		t.Errorf("manifest %+v (ok %v) does not describe the pair", m, ok)
	}
	for kind, want := range map[string]string{storage.Matches: match, storage.Telemetry: telemetry} {
		if got, err := s.Read(kind, "steam", id); err != nil || string(got) != want {
			t.Errorf("%s = %q (%v), want %q", kind, got, err, want)
		}
	}
}

func TestRetry(t *testing.T) {
	const after, reset = "Retry-After", "X-RateLimit-Reset"
	at := func(d time.Duration) string { return strconv.FormatInt(epoch.Add(d).Unix(), 10) }
	status := func(code int, headers ...string) func() (*http.Response, error) {
		return func() (*http.Response, error) { return respond(code, "", headers...), nil }
	}
	broken := func() (*http.Response, error) { return nil, errors.New("synthetic failure") }
	type answers []func() (*http.Response, error)
	for name, tt := range map[string]struct {
		answers answers // then success
		reason  string  // empty means complete
		waited  time.Duration
	}{
		"5xx then success":       {answers{status(503), status(500)}, "", 3200 * time.Millisecond},
		"5xx for good":           {answers{status(503), status(503), status(503)}, "http_503", 3200 * time.Millisecond},
		"network error":          {answers{broken}, "", 1100 * time.Millisecond},
		"429 with Retry-After":   {answers{status(429, after, "7")}, "", 7 * time.Second},
		"429 with reset":         {answers{status(429, reset, at(20*time.Second))}, "", 20 * time.Second},
		"429 with later reset":   {answers{status(429, after, "5", reset, at(30*time.Second))}, "", 30 * time.Second},
		"429 with earlier reset": {answers{status(429, after, "45", reset, at(30*time.Second))}, "", 45 * time.Second},
		"429 without headers":    {answers{status(429)}, "", time.Minute},
		"429 for good":           {answers{status(429), status(429), status(429)}, pubg.ReasonRateLimited, 2 * time.Minute},
		"429 for too long":       {answers{status(429, after, "7200")}, pubg.ReasonRateLimited, 0},
		"404":                    {answers{status(404)}, "", 0}, // reason depends on the stage, set below
		"400":                    {answers{status(400)}, "http_400", 0},
		"401":                    {answers{status(401)}, "http_401", 0},
	} {
		for _, stage := range []string{pubg.StageMatch, pubg.StageTelemetry} {
			t.Run(name+", "+stage, func(t *testing.T) {
				kind, reason := storage.Matches, tt.reason
				if stage == pubg.StageTelemetry {
					kind = storage.Telemetry
				}
				if name == "404" {
					reason = map[string]string{pubg.StageMatch: pubg.ReasonUnavailable, pubg.StageTelemetry: "http_404"}[stage]
				}
				u := &upstream{answer: func(k, _ string, n int) (*http.Response, error) {
					if k == kind && n <= len(tt.answers) {
						return tt.answers[n-1]()
					}
					return nil, nil
				}}
				clock := newClock()
				data := t.TempDir()
				report, err := Run(context.Background(), ids("m1"), data, "r1", options(u, clock))
				if err != nil {
					t.Fatal(err)
				}
				wantGets := len(tt.answers)
				if reason == "" {
					wantGets++
				}
				if got := u.count(kind, "m1"); got != wantGets {
					t.Errorf("%d requests, want %d", got, wantGets)
				}
				if got := clock.Now().Sub(epoch); got != tt.waited {
					t.Errorf("waited %v, want %v", got, tt.waited)
				}
				r := report.Results[0]
				if r.Attempts != wantGets || report.Summary.Retries != wantGets-1 {
					t.Errorf("attempts %d, retries %d, want %d and %d", r.Attempts, report.Summary.Retries, wantGets, wantGets-1)
				}
				if reason == "" {
					wantCounts(t, report.Summary, 1, 0, 0, 0)
					wantPair(t, data, "m1", matchBody("m1", ""), telemetryBody("m1", ""))
				} else {
					wantCounts(t, report.Summary, 0, 0, 1, 0)
					if r.Outcome != pubg.OutcomeFailed || r.Stage != stage || r.Reason != reason || report.Summary.FailedByStage[stage] != 1 {
						t.Errorf("result %+v, want %s: %s", r, stage, reason)
					}
				}
				wantStored(t, data, "r1", report)
			})
		}
	}
}

func TestTimeoutIsRetried(t *testing.T) {
	block := roundTripper(func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	opts := Options{Transport: block, Clock: newClock(), Timeout: time.Millisecond}
	report, err := Run(context.Background(), ids("m1"), t.TempDir(), "r1", opts)
	if err != nil {
		t.Fatal(err)
	}
	if r := report.Results[0]; r.Reason != pubg.ReasonTimeout || r.Attempts != maxAttempts {
		t.Errorf("result %+v", r)
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestRandomJitterRange(t *testing.T) {
	for i := 0; i < 1000; i++ {
		if j := randomJitter(); j < 0 || j > maxJitter {
			t.Fatalf("jitter %v", j)
		}
	}
}

func TestCancelDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u := &upstream{answer: func(kind, id string, n int) (*http.Response, error) {
		if id == "m2" {
			return respond(http.StatusTooManyRequests, ""), nil
		}
		return nil, nil
	}}
	clock := newClock()
	clock.hook = cancel
	opts := options(u, clock)
	opts.Workers = 1
	data := t.TempDir()
	report, err := Run(ctx, ids("m1", "m2", "m3"), data, "r1", opts)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v", err)
	}
	wantCounts(t, report.Summary, 1, 0, 0, 2)
	wantStored(t, data, "r1", report)
	if u.count(storage.Matches, "m2") != 1 || u.count(storage.Matches, "m3") != 0 {
		t.Errorf("requests after cancel: %v", u.gets)
	}
	if clock.Now() != epoch {
		t.Error("slept after cancel")
	}

	// The next run picks up what is left.
	report, err = Run(context.Background(), ids("m1", "m2", "m3"), data, "r2", options(&upstream{}, newClock()))
	if err != nil {
		t.Fatal(err)
	}
	wantCounts(t, report.Summary, 2, 1, 0, 0)
}

func TestCancelDuringRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	opts := Options{Clock: newClock(), Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
		cancel()
		return nil, req.Context().Err()
	})}
	report, err := Run(ctx, ids("m1", "m2"), t.TempDir(), "r1", opts)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v", err)
	}
	wantCounts(t, report.Summary, 0, 0, 0, 2)
}

func TestWorkerLimit(t *testing.T) {
	for _, tt := range []struct{ configured, want int }{{0, DefaultWorkers}, {1, 1}, {3, 3}} {
		t.Run(strconv.Itoa(tt.configured), func(t *testing.T) {
			var mu sync.Mutex
			active, most := 0, 0
			full := make(chan struct{}) // closed once the pool is fully busy
			u := &upstream{answer: func(string, string, int) (*http.Response, error) {
				mu.Lock()
				active++
				if active > most {
					if most = active; most == tt.want {
						close(full)
					}
				}
				mu.Unlock()
				select {
				case <-full:
				case <-time.After(10 * time.Second):
					t.Error("the pool never filled up")
				}
				mu.Lock()
				active--
				mu.Unlock()
				return nil, nil
			}}
			opts := options(u, newClock())
			opts.Workers = tt.configured
			report, err := Run(context.Background(), ids("m1", "m2", "m3", "m4", "m5", "m6", "m7", "m8"), t.TempDir(), "r1", opts)
			if err != nil {
				t.Fatal(err)
			}
			wantCounts(t, report.Summary, 8, 0, 0, 0)
			if most != tt.want || report.Summary.Config.Workers != tt.want {
				t.Errorf("%d requests at once, config %d, want %d", most, report.Summary.Config.Workers, tt.want)
			}
		})
	}
}

func TestFailureDoesNotStopOthersAndRerunRetriesOnlyIt(t *testing.T) {
	data := t.TempDir()
	records := append(ids("m1", "m2", "m3"), ids("m1")...) // m1 is a duplicate
	u := &upstream{answer: func(kind, id string, n int) (*http.Response, error) {
		if id == "m2" {
			return respond(http.StatusNotFound, ""), nil
		}
		return nil, nil
	}}
	report, err := Run(context.Background(), records, data, "r1", options(u, newClock()))
	if err != nil {
		t.Fatal(err)
	}
	wantCounts(t, report.Summary, 2, 0, 1, 0)
	wantStored(t, data, "r1", report)
	if report.Summary.Version != "test" || report.Summary.DownloadedBytes == 0 {
		t.Errorf("summary %+v", report.Summary)
	}

	u = &upstream{}
	if report, err = Run(context.Background(), records, data, "r2", options(u, newClock())); err != nil {
		t.Fatal(err)
	}
	wantCounts(t, report.Summary, 1, 2, 0, 0)
	if u.total() != 2 || u.count(storage.Matches, "m2") != 1 {
		t.Errorf("second run sent %v", u.gets)
	}

	u = &upstream{}
	if report, err = Run(context.Background(), records, data, "r3", options(u, newClock())); err != nil {
		t.Fatal(err)
	}
	wantCounts(t, report.Summary, 0, 3, 0, 0)
	wantStored(t, data, "r3", report)
	if u.total() != 0 {
		t.Errorf("third run sent %v", u.gets)
	}
	for _, r := range report.Results {
		if r.Outcome != pubg.OutcomeSkipped || r.Attempts != 0 || r.DownloadedBytes != 0 {
			t.Errorf("result %+v, want skipped", r)
		}
	}
}

func TestRecovery(t *testing.T) {
	match, telemetry := matchBody("m1", ""), telemetryBody("m1", "")
	corrupt := func(kind string) func(*testing.T, *storage.Store) {
		return func(t *testing.T, s *storage.Store) {
			path := s.Path(kind, "steam", "m1")
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, raw[:len(raw)/2], 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	missing := func(kinds ...string) func(*testing.T, *storage.Store) {
		return func(t *testing.T, s *storage.Store) {
			for _, kind := range kinds {
				if err := os.Remove(s.Path(kind, "steam", "m1")); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for name, tt := range map[string]struct {
		damage                   func(*testing.T, *storage.Store)
		matchGets, telemetryGets int
	}{
		"telemetry cut":     {corrupt(storage.Telemetry), 0, 1},
		"telemetry missing": {missing(storage.Telemetry), 0, 1},
		"match cut":         {corrupt(storage.Matches), 1, 0},
		"match missing":     {missing(storage.Matches), 1, 0},
		"both missing":      {missing(storage.Matches, storage.Telemetry), 1, 1},
		// Without a manifest nothing proves that the telemetry belongs to the
		// match. "manifest missing" is also the state after a crash just before
		// the manifest was published.
		"manifest cut":        {corrupt(storage.Manifests), 0, 1},
		"manifest missing":    {missing(storage.Manifests), 0, 1},
		"only match left":     {missing(storage.Manifests, storage.Telemetry), 0, 1},
		"only telemetry left": {missing(storage.Manifests, storage.Matches), 1, 1},
		"valid JSON, wrong checksum": {func(t *testing.T, s *storage.Store) {
			if err := os.WriteFile(s.Path(storage.Telemetry, "steam", "m1"), []byte(telemetryBody("m1", "changed")), 0o600); err != nil {
				t.Fatal(err)
			}
		}, 0, 1},
		"no manifest, telemetry cut": {func(t *testing.T, s *storage.Store) {
			missing(storage.Manifests)(t, s)
			corrupt(storage.Telemetry)(t, s)
		}, 0, 1},
	} {
		t.Run(name, func(t *testing.T) {
			data := t.TempDir()
			if _, err := Run(context.Background(), ids("m1"), data, "r1", options(&upstream{}, newClock())); err != nil {
				t.Fatal(err)
			}
			tt.damage(t, storage.New(data))

			u := &upstream{}
			report, err := Run(context.Background(), ids("m1"), data, "r2", options(u, newClock()))
			if err != nil {
				t.Fatal(err)
			}
			wantCounts(t, report.Summary, 1, 0, 0, 0)
			wantPair(t, data, "m1", match, telemetry)
			if m, n := u.count(storage.Matches, "m1"), u.count(storage.Telemetry, "m1"); m != tt.matchGets || n != tt.telemetryGets {
				t.Errorf("%d match and %d telemetry requests, want %d and %d", m, n, tt.matchGets, tt.telemetryGets)
			}

			u = &upstream{}
			if report, err = Run(context.Background(), ids("m1"), data, "r3", options(u, newClock())); err != nil {
				t.Fatal(err)
			}
			wantCounts(t, report.Summary, 0, 1, 0, 0)
			if u.total() != 0 {
				t.Errorf("run after recovery sent %v", u.gets)
			}
		})
	}
}

// C003-06: matching checksums are not enough when the manifest lacks a required
// field. The match is kept and the telemetry is linked to it again.
func TestRecoveryFromIncompleteManifest(t *testing.T) {
	for _, field := range []string{"fetched_at", "telemetry_verification"} {
		for name, value := range map[string]any{"missing": nil, "null": json.RawMessage("null"), "empty": "", "unsupported": "file_name"} {
			t.Run(field+" "+name, func(t *testing.T) {
				data := t.TempDir()
				if _, err := Run(context.Background(), ids("m1"), data, "r1", options(&upstream{}, newClock())); err != nil {
					t.Fatal(err)
				}
				path := storage.New(data).Path(storage.Manifests, "steam", "m1")
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				var manifest map[string]any
				if err := json.Unmarshal(raw, &manifest); err != nil {
					t.Fatal(err)
				}
				if _, ok := manifest[field]; !ok {
					t.Fatal("the published manifest has no such field")
				}
				if manifest[field] = value; value == nil {
					delete(manifest, field)
				}
				if raw, err = json.Marshal(manifest); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, raw, 0o600); err != nil {
					t.Fatal(err)
				}

				// A failed download must not turn the pair into a good one.
				u := &upstream{answer: func(string, string, int) (*http.Response, error) { return respond(http.StatusNotFound, ""), nil }}
				report, err := Run(context.Background(), ids("m1"), data, "r2", options(u, newClock()))
				if err != nil {
					t.Fatal(err)
				}
				wantCounts(t, report.Summary, 0, 0, 1, 0)

				u = &upstream{}
				clock := newClock()
				clock.now = epoch.Add(time.Hour)
				if report, err = Run(context.Background(), ids("m1"), data, "r3", options(u, clock)); err != nil {
					t.Fatal(err)
				}
				wantCounts(t, report.Summary, 1, 0, 0, 0)
				wantPair(t, data, "m1", matchBody("m1", ""), telemetryBody("m1", ""))
				if m, n := u.count(storage.Matches, "m1"), u.count(storage.Telemetry, "m1"); m != 0 || n != 1 {
					t.Errorf("%d match and %d telemetry requests, want 0 and 1", m, n)
				}
				m, _ := storage.New(data).Manifest("steam", "m1")
				if !m.FetchedAt.Equal(clock.Now()) || m.TelemetryVerification != storage.VerifiedByAssetLink {
					t.Errorf("manifest after recovery: %+v", m)
				}

				u = &upstream{}
				if report, err = Run(context.Background(), ids("m1"), data, "r4", options(u, newClock())); err != nil {
					t.Fatal(err)
				}
				wantCounts(t, report.Summary, 0, 1, 0, 0)
				if u.total() != 0 {
					t.Errorf("run after recovery sent %v", u.gets)
				}
			})
		}
	}
}

// Valid telemetry of another match must never be recorded as complete.
func TestRecoveryDetectsSwappedTelemetry(t *testing.T) {
	for name, keepManifests := range map[string]bool{"with manifests": true, "without manifests": false} {
		t.Run(name, func(t *testing.T) {
			data := t.TempDir()
			if _, err := Run(context.Background(), ids("m1", "m2"), data, "r1", options(&upstream{}, newClock())); err != nil {
				t.Fatal(err)
			}
			s := storage.New(data)
			for id, other := range map[string]string{"m1": "m2", "m2": "m1"} {
				if err := os.WriteFile(s.Path(storage.Telemetry, "steam", id), []byte(telemetryBody(other, "")), 0o600); err != nil {
					t.Fatal(err)
				}
				if !keepManifests {
					if err := os.Remove(s.Path(storage.Manifests, "steam", id)); err != nil {
						t.Fatal(err)
					}
				}
			}

			u := &upstream{}
			report, err := Run(context.Background(), ids("m1", "m2"), data, "r2", options(u, newClock()))
			if err != nil {
				t.Fatal(err)
			}
			wantCounts(t, report.Summary, 2, 0, 0, 0)
			for _, id := range []string{"m1", "m2"} {
				wantPair(t, data, id, matchBody(id, ""), telemetryBody(id, ""))
				if m, n := u.count(storage.Matches, id), u.count(storage.Telemetry, id); m != 0 || n != 1 {
					t.Errorf("%s: %d match and %d telemetry requests, want 0 and 1", id, m, n)
				}
			}
		})
	}
}

// failingResults fails the nth write or sync, counting from 1. A failing write
// leaves half a line behind.
type failingResults struct {
	*os.File
	write, sync int
}

var errDisk = errors.New("synthetic disk failure")

func (f *failingResults) Write(p []byte) (int, error) {
	if f.write--; f.write == 0 {
		n, err := f.File.Write(p[:len(p)/2])
		return n, errors.Join(errDisk, err)
	}
	return f.File.Write(p)
}

func (f *failingResults) Sync() error {
	if f.sync--; f.sync == 0 {
		return errDisk
	}
	return f.File.Sync()
}

func TestUnsavedResultIsPending(t *testing.T) {
	for name, fail := range map[string]failingResults{"write": {write: 2}, "sync": {sync: 2}} {
		t.Run(name, func(t *testing.T) {
			data := t.TempDir()
			opts := options(&upstream{}, newClock())
			opts.CreateResults = func(path string) (ResultsFile, error) {
				file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
				if err != nil {
					return nil, err
				}
				return &failingResults{file, fail.write, fail.sync}, nil
			}
			report, err := Run(context.Background(), ids("m1", "m2", "m3", "m4"), data, "r1", opts)
			if !errors.Is(err, errDisk) {
				t.Errorf("err = %v", err)
			}
			wantCounts(t, report.Summary, 1, 0, 0, 3)
			wantStored(t, data, "r1", report)

			// Pairs whose result was lost are good and need no request.
			u := &upstream{}
			if report, err = Run(context.Background(), ids("m1", "m2", "m3", "m4"), data, "r2", options(u, newClock())); err != nil {
				t.Fatal(err)
			}
			s := report.Summary
			if s.Skipped < 2 || s.Complete+s.Skipped != 4 || u.total() != 2*s.Complete {
				t.Errorf("second run: %+v after %d requests", s, u.total())
			}
		})
	}
}

// Telemetry is only kept next to the match it was downloaded for.
func TestRecoveryDoesNotMixVersions(t *testing.T) {
	data := t.TempDir()
	if _, err := Run(context.Background(), ids("m1"), data, "r1", options(&upstream{version: "old"}, newClock())); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(storage.New(data).Path(storage.Matches, "steam", "m1")); err != nil {
		t.Fatal(err)
	}
	if _, err := Run(context.Background(), ids("m1"), data, "r2", options(&upstream{version: "new"}, newClock())); err != nil {
		t.Fatal(err)
	}
	wantPair(t, data, "m1", matchBody("m1", "new"), telemetryBody("m1", "new"))
}

func TestFailedRepairChangesNothing(t *testing.T) {
	data := t.TempDir()
	if _, err := Run(context.Background(), ids("m1"), data, "r1", options(&upstream{}, newClock())); err != nil {
		t.Fatal(err)
	}
	s := storage.New(data)
	if err := os.Remove(s.Path(storage.Telemetry, "steam", "m1")); err != nil {
		t.Fatal(err)
	}
	u := &upstream{answer: func(string, string, int) (*http.Response, error) { return respond(http.StatusOK, "[]"), nil }}
	report, err := Run(context.Background(), ids("m1"), data, "r2", options(u, newClock()))
	if err != nil {
		t.Fatal(err)
	}
	wantCounts(t, report.Summary, 0, 0, 1, 0)
	if m, ok := s.Manifest("steam", "m1"); !ok || !s.Verify(storage.Matches, "steam", "m1", m.Match()) {
		t.Error("the good match or its manifest changed")
	}
}

func TestConcurrentRunsShareAMatch(t *testing.T) {
	data := t.TempDir()
	u := &upstream{}
	reports := make([]Report, 4)
	var wg sync.WaitGroup
	for i := range reports {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var err error
			if reports[i], err = Run(context.Background(), ids("m1"), data, fmt.Sprintf("r%d", i), options(u, newClock())); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	complete, skipped := 0, 0
	for _, r := range reports {
		complete += r.Summary.Complete
		skipped += r.Summary.Skipped
	}
	if complete != 1 || skipped != 3 || u.total() != 2 {
		t.Errorf("complete %d, skipped %d, requests %v", complete, skipped, u.gets)
	}
	wantPair(t, data, "m1", matchBody("m1", ""), telemetryBody("m1", ""))
}

func TestStorageFailureStopsNewWork(t *testing.T) {
	data := t.TempDir()
	if err := os.MkdirAll(filepath.Join(data, "bronze", "telemetry", "steam", "m2.json"), 0o755); err != nil {
		t.Fatal(err)
	}
	u := &upstream{}
	opts := options(u, newClock())
	opts.Workers = 1
	report, err := Run(context.Background(), ids("m1", "m2", "m3"), data, "r1", opts)
	if err == nil || strings.Contains(err.Error(), "SECRET") {
		t.Errorf("err = %v", err)
	}
	wantCounts(t, report.Summary, 1, 0, 1, 1)
	wantStored(t, data, "r1", report)
	if r := report.Results[1]; r.Stage != pubg.StageStorage || r.Reason != pubg.ReasonWriteFailed {
		t.Errorf("result %+v", r)
	}
	if u.count(storage.Matches, "m3") != 0 {
		t.Error("started m3 after a storage failure")
	}
	wantPair(t, data, "m1", matchBody("m1", ""), telemetryBody("m1", ""))
}

func TestRunRefused(t *testing.T) {
	u := &upstream{}
	for name, tt := range map[string]struct {
		runID  string
		record discovery.Record
	}{
		"run ID":   {"../x", discovery.Record{Shard: "steam", MatchID: "m1"}},
		"shard":    {"r1", discovery.Record{Shard: "../x", MatchID: "m1"}},
		"match ID": {"r1", discovery.Record{Shard: "steam", MatchID: "../x"}},
	} {
		data := filepath.Join(t.TempDir(), "data")
		if _, err := Run(context.Background(), []discovery.Record{tt.record}, data, tt.runID, options(u, newClock())); err == nil {
			t.Errorf("%s: accepted", name)
		}
		if _, err := os.Stat(data); !os.IsNotExist(err) {
			t.Errorf("%s: wrote files (%v)", name, err)
		}
	}

	data := t.TempDir()
	if _, err := Run(context.Background(), nil, data, "r1", options(u, newClock())); err != nil {
		t.Errorf("empty snapshot: %v", err)
	}
	if _, err := Run(context.Background(), ids("m1"), data, "r1", options(u, newClock())); !errors.Is(err, pubg.ErrResultsExist) {
		t.Errorf("reused run ID: err = %v", err)
	}

	data = t.TempDir()
	if err := os.Mkdir(filepath.Join(data, "bronze"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(data, "bronze", "manifests")); err != nil {
		t.Skipf("platform limitation: cannot create symlinks here: %v", err)
	}
	if _, err := Run(context.Background(), ids("m1"), data, "r1", options(u, newClock())); err == nil {
		t.Error("symlinked manifests accepted")
	}
	if u.total() != 0 {
		t.Errorf("refused runs sent %v", u.gets)
	}
}

const (
	fakeKey     = "synthetic-key-123"
	samplesBody = `{"data":{"relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}}}`
)

func newSamples(t *testing.T, clock *fakeClock, answer func(n int) *http.Response) (*Samples, *int) {
	t.Helper()
	requests := 0
	s, err := NewSamples(fakeKey, Options{Clock: clock, Jitter: func() time.Duration { return 0 }, Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
		requests++
		if req.Header.Get("Authorization") != "Bearer "+fakeKey {
			t.Error("request without the key")
		}
		return answer(requests), nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	return s, &requests
}

func TestSamplesQuota(t *testing.T) {
	clock := newClock()
	s, requests := newSamples(t, clock, func(int) *http.Response { return respond(http.StatusOK, samplesBody) })
	for i := 1; i <= 11; i++ {
		if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
			t.Fatal(err)
		}
		want := time.Duration(0)
		if i == 11 {
			want = time.Minute
		}
		if got := clock.Now().Sub(epoch); got != want {
			t.Errorf("request %d at %v, want %v", i, got, want)
		}
	}
	if *requests != 11 {
		t.Errorf("%d requests", *requests)
	}
}

func TestSamplesRetry(t *testing.T) {
	reset := strconv.FormatInt(epoch.Add(25*time.Second).Unix(), 10)
	for name, tt := range map[string]struct {
		first    *http.Response
		reason   string // empty means the second request succeeds
		requests int
		waited   time.Duration
	}{
		"429":       {respond(429, "", "Retry-After", "5", "X-RateLimit-Remaining", "0", "X-RateLimit-Reset", reset), "", 2, 25 * time.Second},
		"503":       {respond(503, ""), "", 2, time.Second},
		"exhausted": {respond(503, "", "X-RateLimit-Remaining", "0", "X-RateLimit-Reset", reset), "", 2, 25 * time.Second},
		"401":       {respond(401, ""), pubg.ReasonUnauthorized, 1, 0},
		"403":       {respond(403, ""), pubg.ReasonUnauthorized, 1, 0},
	} {
		t.Run(name, func(t *testing.T) {
			clock := newClock()
			s, requests := newSamples(t, clock, func(n int) *http.Response {
				if n == 1 {
					return tt.first
				}
				return respond(http.StatusOK, samplesBody)
			})
			got, err := s.MatchIDs(context.Background(), "steam", time.Time{})
			var fetchErr *pubg.Error
			if tt.reason == "" {
				if err != nil || !reflect.DeepEqual(got, []string{"m1"}) {
					t.Errorf("ids %v, err %v", got, err)
				}
			} else if !errors.As(err, &fetchErr) || fetchErr.Reason != tt.reason {
				t.Errorf("err = %v, want %s", err, tt.reason)
			}
			if *requests != tt.requests || clock.Now().Sub(epoch) != tt.waited {
				t.Errorf("%d requests, waited %v; want %d, %v", *requests, clock.Now().Sub(epoch), tt.requests, tt.waited)
			}
		})
	}
}

// C003-07: B is sent but unanswered when A's response reports one request left.
func TestSamplesPendingRequestCounts(t *testing.T) {
	clock := newClock()
	started, release := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	var sent []time.Duration
	s, err := NewSamples(fakeKey, Options{Clock: clock, Transport: roundTripper(func(*http.Request) (*http.Response, error) {
		mu.Lock()
		sent = append(sent, clock.Now().Sub(epoch))
		n := len(sent)
		mu.Unlock()
		switch n {
		case 1: // B
			close(started)
			<-release
		case 2: // A
			reset := strconv.FormatInt(epoch.Add(30*time.Second).Unix(), 10)
			return respond(http.StatusOK, samplesBody, "X-RateLimit-Remaining", "1", "X-RateLimit-Reset", reset), nil
		}
		return respond(http.StatusOK, samplesBody), nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	get := func() error {
		_, err := s.MatchIDs(context.Background(), "steam", time.Time{})
		return err
	}
	done := make(chan error, 1)
	go func() { done <- get() }()
	<-started
	errA, errC := get(), get()
	close(release)
	if errB := <-done; errA != nil || errB != nil || errC != nil {
		t.Fatalf("errors %v, %v, %v", errA, errB, errC)
	}
	if want := []time.Duration{0, 0, 30 * time.Second}; !reflect.DeepEqual(sent, want) {
		t.Errorf("requests at %v, want %v", sent, want)
	}
}

// C003-08: a 429 holds every request of the key, whatever becomes of the
// request that received it.
func TestSamplesRateLimitIsShared(t *testing.T) {
	const after = "Retry-After"
	reset := strconv.FormatInt(epoch.Add(45*time.Second).Unix(), 10)
	for name, tt := range map[string]struct {
		headers []string
		limited int  // leading 429 responses
		cancel  bool // cancel A when it starts to wait
		want    []time.Duration
	}{
		"canceled":        {[]string{after, "30"}, 1, true, []time.Duration{0, 30 * time.Second}},
		"later reset":     {[]string{after, "5", "X-RateLimit-Reset", reset}, 1, true, []time.Duration{0, 45 * time.Second}},
		"later retry":     {[]string{after, "50", "X-RateLimit-Reset", reset}, 1, true, []time.Duration{0, 50 * time.Second}},
		"without headers": {nil, 1, true, []time.Duration{0, time.Minute}},
		"out of attempts": {[]string{after, "30"}, 3, false, []time.Duration{0, 30 * time.Second, 60 * time.Second, 90 * time.Second}},
		"too long":        {[]string{after, "7200"}, 1, false, []time.Duration{0, 2 * time.Hour}},
	} {
		t.Run(name, func(t *testing.T) {
			clock := newClock()
			var sent []time.Duration
			s, _ := newSamples(t, clock, func(n int) *http.Response {
				sent = append(sent, clock.Now().Sub(epoch))
				if n <= tt.limited {
					return respond(http.StatusTooManyRequests, "", tt.headers...)
				}
				return respond(http.StatusOK, samplesBody)
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tt.cancel {
				clock.hook = cancel
			}
			if _, err := s.MatchIDs(ctx, "steam", time.Time{}); err == nil || errors.Is(err, context.Canceled) != tt.cancel {
				t.Fatalf("A: err = %v", err)
			}
			clock.hook = nil
			if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
				t.Fatalf("B: err = %v", err)
			}
			if !reflect.DeepEqual(sent, tt.want) {
				t.Errorf("requests at %v, want %v", sent, tt.want)
			}
		})
	}

	t.Run("while A waits", func(t *testing.T) {
		clock := newClock()
		var sent []time.Duration
		s, _ := newSamples(t, clock, func(n int) *http.Response {
			sent = append(sent, clock.Now().Sub(epoch))
			if n == 1 {
				return respond(http.StatusTooManyRequests, "", after, "30")
			}
			return respond(http.StatusOK, samplesBody)
		})
		var errB error
		clock.hook = func() {
			clock.hook = nil
			_, errB = s.MatchIDs(context.Background(), "steam", time.Time{})
		}
		_, errA := s.MatchIDs(context.Background(), "steam", time.Time{})
		if errA != nil || errB != nil {
			t.Fatalf("errors %v, %v", errA, errB)
		}
		// The fake clock adds A's own 30s after B has moved it.
		if want := []time.Duration{0, 30 * time.Second, 60 * time.Second}; !reflect.DeepEqual(sent, want) {
			t.Errorf("requests at %v, want %v", sent, want)
		}
	})
}

func TestSamplesBadShardSpendsNoQuota(t *testing.T) {
	clock := newClock()
	s, requests := newSamples(t, clock, func(int) *http.Response { return respond(http.StatusOK, samplesBody) })
	for i := 0; i < 11; i++ {
		if _, err := s.MatchIDs(context.Background(), "../x", time.Time{}); err == nil {
			t.Fatal("bad shard accepted")
		}
	}
	if *requests != 0 || clock.Now() != epoch {
		t.Errorf("%d requests, waited %v", *requests, clock.Now().Sub(epoch))
	}
}

func TestSamplesCanceledDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	clock := newClock()
	clock.hook = cancel
	s, requests := newSamples(t, clock, func(int) *http.Response { return respond(503, "") })
	if _, err := s.MatchIDs(ctx, "steam", time.Time{}); !errors.Is(err, context.Canceled) || *requests != 1 {
		t.Errorf("err %v after %d requests", err, *requests)
	}
}
