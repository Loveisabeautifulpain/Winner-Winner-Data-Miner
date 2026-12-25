package acceptance

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/collector"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/limiter"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

/*
TASK-003 Independent QA Acceptance Suite (FR02, Q3-Q5, concurrent recoverable collector)

Expected outcomes derived from tasks/TASK-003.md, docs/testing/test-strategy.md (Q3-Q5),
docs/research/pubg-api.md, docs/architecture/data-model.md,
docs/architecture/high-level-design.md, and services/collector.md before inspecting code:

- AC1 (Concurrency, quota, fake clock, retries, permanent errors, cancel, key isolation):
  * Default worker pool size is 2; in-flight concurrent requests never exceed configured
    --workers (tested for default 2, configured 1, and configured 3); invalid --workers
    (<=0), --timeout (<=0), and --max-body-bytes (<=0) fail CLI parsing with exit 2.
  * In-process Samples limiter enforces 10 requests per sliding 60s window when rate-limit
    headers are absent, caps to X-RateLimit-Limit when server reports a lower limit, never
    exceeds the configured local limit when server reports a higher limit, waits until
    X-RateLimit-Reset when X-RateLimit-Remaining == 0 (or full 60s window if reset is
    absent/past), accounts for in-flight granted permits not yet reflected in server-reported
    X-RateLimit-Remaining (e.g., when A and B are granted and A returns remaining=1 with
    reset in 30s while B is still in-flight or failed without headers, C MUST NOT be sent
    before reset), preserves active exhaustion bounds when out-of-order responses arrive
    late with higher remaining/earlier reset (no early GET), preserves the lowest active
    X-RateLimit-Limit across its active reset or 60s window even when a stale late response
    reports a higher X-RateLimit-Limit without X-RateLimit-Remaining (and recovers on
    schedule once that reset/window expires), and cancels promptly during quota waits.
  * Match and telemetry requests never send Authorization (including across HTTPS redirects),
    even when PUBG_API_KEY is set in the environment.
  * HTTP 429 respects valid Retry-After (delta seconds or HTTP-date) and X-RateLimit-Reset
    (Unix seconds), choosing the later timestamp, falls back to 60s if neither is usable,
    fails fast with reason=rate_limited without sleeping if required wait exceeds 1h, and
    caps total attempts at 3 per request.
  * On a shared Samples client/key, receiving HTTP 429 immediately updates the shared
    limiter's cooldown deadline (later of valid Retry-After and X-RateLimit-Reset, default
    60s, never shortened by an earlier deadline) BEFORE checking cancellation or retry
    exhaustion: independent requests sharing the client MUST wait until that shared deadline
    even when remaining/reset headers are absent, while the 429 request is waiting, when it
    is canceled before or during backoff, or when it exhausts all 3 retry attempts.
  * HTTP 5xx, network errors, timeouts, and truncated bodies retry up to 3 total attempts
    with backoff 1s then 2s plus jitter in [0, 500ms] verified on a fake clock.
  * Permanent failures (401/403 on Samples, 404 unavailable on match, missing/ambiguous
    asset, invalid JSON, wrong match ID, empty/corrupt telemetry, plain or gzip-decompressed
    body exceeding MaxBodyBytes) do not retry (1 attempt, 0 sleeps).
  * Context cancellation during 5xx/429 backoff or quota wait exits promptly without further
    attempts, records no final result line for interrupted/unstarted IDs, counts them as
    pending in summary.json, and returns context.Canceled.

- AC2 (Atomic storage, manifest last, crash recovery, corrupt checksums, provenance, concurrent dupes):
  * Match, telemetry, and manifest files are written atomically with 0600 permissions
    (Unix), exact decompressed bytes, manifest written last with schema_version=1,
    shard, match_id, fetched_at (UTC), match_bytes, telemetry_bytes, match_sha256,
    telemetry_sha256, telemetry_verification="asset_link", status="complete", and zero
    leftover .tmp-* files.
  * Provenance link verification (data-model.md): filenames never prove telemetry belongs
    to a match. Without a valid manifest (crash before manifest, corrupt manifest JSON, or
    manifest missing/zero fetched_at or missing/empty/unsupported telemetry_verification
    even when match/telemetry checksums match), a valid local match is kept (0 match GETs)
    while telemetry MUST be re-fetched through the match's asset link (1 telemetry GET)
    before writing a complete manifest with non-zero fetched_at and
    telemetry_verification="asset_link". Swapped valid telemetry between matches without a
    valid manifest (or under an unverified manifest with matching swapped checksum) is
    rejected and replaced with authentic telemetry. Once a valid manifest exists, reruns
    skip with 0 GETs.
  * Crash after match written (no telemetry/manifest): recovery verifies good match and
    issues 0 match GETs and 1 telemetry GET, then writes telemetry and manifest.
  * Orphan telemetry without match or manifest: re-fetches both match and telemetry.
  * Corrupt telemetry checksum with valid manifest & good match: 0 match GETs, 1 telemetry
    GET, repairs telemetry and manifest, outcome=complete.
  * Corrupt match checksum with valid manifest & good telemetry: if server returns identical
    match digest, 1 match GET and 0 telemetry GETs; if server returns a different match
    digest (counterexample), telemetry MUST also be re-fetched so mismatched versions are
    never paired.
  * Concurrent duplicate (shard, match_id) inside one run is deduplicated to 1 download and
    1 result line; concurrent runs targeting the same (shard, match_id) serialize via Claim
    without races, performing 1 download total (first completes, second skips with 0 GETs).

- AC3 (Zero-GET snapshot rerun, error isolation, summary/results consistency, exit status):
  * Rerunning a snapshot with a new run ID issues 0 HTTP GETs for already-complete pairs
    with valid manifests, marks them skipped with attempts=0, and exits 0 (verified via
    both exported API and compiled CLI binary).
  * A failing match ID does not stop independent match IDs in the same run.
  * summary.json balances: attempted == complete + failed and
    unique_ids == attempted + skipped + pending, with failed_by_stage matching results.jsonl.
  * Results/summary I/O failures (Write/Sync/Close error on results.jsonl or summary write
    failure) return a non-nil run error, never overcount unsaved results in summary.json,
    truncate partial/unsynced bytes so results.jsonl agrees with summary.json, and cause
    nonzero CLI exit.
  * CLI exit code is 0 when all IDs are complete/skipped with no I/O error, nonzero (1)
    when failed > 0 or pending > 0 or fatal I/O error occurs, and 2 for invalid flags.

- AC4 (Build/race readiness, Docker & runbook contract):
  * All tests are race-detector safe (go test -race) and strictly offline.
  * Dockerfile builds ./cmd/collector in a multi-stage non-root image without embedding keys;
    .dockerignore excludes secrets and local data; services/collector.md documents mounting
    /data and passing PUBG_API_KEY at runtime via -e.

- Injection seam gap notes:
  * cmd/collector keeps deps (transport, clock, getenv, now, createResults) and runWith
    unexported, and internal/pubg hardcodes apiBase = "https://api.pubg.com/shards/".
    Full network, fake clock, concurrency-gate, 429/5xx, mid-backoff cancel, and
    results.jsonl Write/Sync/Close fault flows are therefore verified via exported
    internal/collector (including Options.CreateResults), internal/limiter,
    internal/storage, and internal/pubg APIs with injected mocks. All feasible end-to-end
    CLI contracts (--workers/--timeout/--max-body-bytes validation, zero-GET rerun exit 0,
    unmanifested/incomplete-manifest pair rejection exit 1, summary write I/O failure
    exit 1, duplicate run ID rejection, and key redaction) are executed directly against
    the compiled collector binary with a broken proxy env to guarantee zero external
    network calls.
  * internal/storage keeps var rename = os.Rename unexported, so deterministic mid-publish
    crash states (match-only, match+telemetry without manifest, swapped telemetry, orphan
    telemetry, incomplete/corrupt manifest/telemetry/match checksums, and target-directory
    publish collisions) are staged directly on disk in isolated temp data directories.

- Offline replay review notes (controller-only cmd/collector/replay_test.go TestLocalReplay003):
  * Uses 16 fixed reason codes (MATCH_JSON, MATCH_ID, ASSET, TELEMETRY_JSON, EMPTY, SIZE,
    REDIRECT, AUTH, TIMEOUT, WRITE, CHECKSUM, MANIFEST, SUMMARY, RERUN, EXTRA_GET, OTHER)
    and single-line REPLAY_OK / REPLAY_FAIL outputs that never leak IDs, paths, URLs, or
    payloads.
  * Bounds both raw file reads and gzip decompression via io.LimitReader(limit+1), returning
    SIZE before passing bodies to collect, with unit tests at limit-1, limit, limit+1, and
    100*limit for both plain and gzip match/telemetry files.
  * Verifies HTTP GET method enforcement in replayTransport (rejecting non-GET methods while
    tracking total requests), 2 GETs on cold run, 0 requests + skipped + shard/match_id match
    on rerun with new run ID, no Authorization header, decompressed byte equality, SHA-256
    checksums, balanced summary, and manifest schema_version=1, fetched_at, and
    telemetry_verification="asset_link".
*/

const (
	task003FakeAPIKey   = "SYNTH-T003-PUBG-KEY-11223344"
	task003SignedSecret = "SYNTH-T003-SIGNED-SECRET-9988"
)

type task003RoundTripFunc func(*http.Request) (*http.Response, error)

func (f task003RoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type task003FakeClock struct {
	mu      sync.Mutex
	now     time.Time
	sleeps  []time.Duration
	onSleep func(ctx context.Context, d time.Duration) error
}

func task003NewFakeClock(start time.Time) *task003FakeClock {
	return &task003FakeClock{now: start.UTC()}
}

func (c *task003FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *task003FakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	c.sleeps = append(c.sleeps, d)
	hook := c.onSleep
	c.mu.Unlock()

	if hook != nil {
		return hook(ctx, d)
	}
	c.mu.Lock()
	if d > 0 {
		c.now = c.now.Add(d)
	}
	c.mu.Unlock()
	return ctx.Err()
}

func (c *task003FakeClock) Sleeps() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]time.Duration, len(c.sleeps))
	copy(out, c.sleeps)
	return out
}

func (c *task003FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type task003FaultResultsFile struct {
	file        *os.File
	failWriteAt int
	failSyncAt  int
	failClose   bool
	writes      int
	syncs       int
}

func (f *task003FaultResultsFile) Write(p []byte) (int, error) {
	f.writes++
	if f.failWriteAt > 0 && f.writes == f.failWriteAt {
		// Write a partial line before failing to verify rollback truncation.
		partial := len(p) / 2
		if partial == 0 && len(p) > 0 {
			partial = 1
		}
		n, _ := f.file.Write(p[:partial])
		return n, errors.New("injected results write error")
	}
	return f.file.Write(p)
}

func (f *task003FaultResultsFile) Sync() error {
	f.syncs++
	if f.failSyncAt > 0 && f.syncs == f.failSyncAt {
		return errors.New("injected results sync error")
	}
	return f.file.Sync()
}

func (f *task003FaultResultsFile) Truncate(size int64) error {
	return f.file.Truncate(size)
}

func (f *task003FaultResultsFile) Close() error {
	err := f.file.Close()
	if f.failClose {
		return errors.New("injected results close error")
	}
	return err
}

func task003Resp(req *http.Request, status int, body []byte, headers ...string) *http.Response {
	h := http.Header{}
	for i := 0; i+1 < len(headers); i += 2 {
		h.Add(headers[i], headers[i+1])
	}
	return &http.Response{
		StatusCode:    status,
		Header:        h,
		ContentLength: int64(len(body)),
		Body:          io.NopCloser(bytes.NewReader(body)),
		Request:       req,
	}
}

func task003MakeMatchJSON(shard, matchID, telemetryURL string) []byte {
	return []byte(fmt.Sprintf(
		`{"data":{"type":"match","id":%q,"attributes":{"shardId":%q,"gameMode":"squad-fpp","mapName":"Baltic_Main"},"relationships":{"assets":{"data":[{"type":"asset","id":"asset-%s"}]}}},"included":[{"type":"asset","id":"distractor","attributes":{"URL":"https://example.invalid/distractor"}},{"type":"asset","id":"asset-%s","attributes":{"URL":%q}}]}`,
		matchID, shard, matchID, matchID, telemetryURL,
	))
}

func task003MakeTelemetryJSON(damage int) []byte {
	return []byte(fmt.Sprintf(
		`[{"_T":"LogPlayerTakeDamage","_D":"2026-12-20T00:00:00Z","attacker":{"teamId":1},"victim":{"teamId":2,"location":{"x":3000,"y":0,"z":0}},"damage":%d,"damageTypeCategory":"Damage_Gun"}]`,
		damage,
	))
}

func task003MakeSamplesJSON(ids ...string) []byte {
	var parts []string
	for _, id := range ids {
		parts = append(parts, fmt.Sprintf(`{"type":"match","id":%q}`, id))
	}
	return []byte(fmt.Sprintf(`{"data":{"type":"sample","relationships":{"matches":{"data":[%s]}}}}`, strings.Join(parts, ",")))
}

func task003BrokenProxyEnv(extra ...string) []string {
	env := []string{
		"HTTP_PROXY=http://127.0.0.1:1",
		"HTTPS_PROXY=http://127.0.0.1:1",
		"ALL_PROXY=http://127.0.0.1:1",
		"NO_PROXY=",
	}
	return append(env, extra...)
}

func task003GzipBytes(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func task003SHA256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func task003ReadSummary(t *testing.T, dataDir, runID string) collector.Summary {
	t.Helper()
	raw, err := os.ReadFile(collector.SummaryPath(dataDir, runID))
	if err != nil {
		t.Fatalf("read summary.json for %s: %v", runID, err)
	}
	var s collector.Summary
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatalf("unmarshal summary.json for %s: %v", runID, err)
	}
	return s
}

func task003ReadResults(t *testing.T, dataDir, runID string) []pubg.Result {
	t.Helper()
	raw, err := os.ReadFile(pubg.ResultsPath(dataDir, runID))
	if err != nil {
		t.Fatalf("read results.jsonl for %s: %v", runID, err)
	}
	var out []pubg.Result
	dec := json.NewDecoder(bytes.NewReader(raw))
	for dec.More() {
		var r pubg.Result
		if err := dec.Decode(&r); err != nil {
			t.Fatalf("decode results.jsonl for %s: %v", runID, err)
		}
		out = append(out, r)
	}
	return out
}

func task003AssertSummaryBalanced(t *testing.T, s collector.Summary) {
	t.Helper()
	if s.Attempted != s.Complete+s.Failed {
		t.Errorf("summary imbalance: attempted=%d != complete(%d)+failed(%d)", s.Attempted, s.Complete, s.Failed)
	}
	if s.UniqueIDs != s.Attempted+s.Skipped+s.Pending {
		t.Errorf("summary imbalance: unique_ids=%d != attempted(%d)+skipped(%d)+pending(%d)", s.UniqueIDs, s.Attempted, s.Skipped, s.Pending)
	}
}

func task003AssertNoBronzeTemps(t *testing.T, dataDir, shard string) {
	t.Helper()
	for _, kind := range []string{storage.Matches, storage.Telemetry, storage.Manifests} {
		dir := filepath.Join(dataDir, "bronze", kind, shard)
		entries, err := os.ReadDir(dir)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			t.Errorf("readdir %s: %v", dir, err)
			continue
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".tmp") {
				t.Errorf("leftover temp file %q in %s", e.Name(), dir)
			}
		}
	}
}

func task003AssertFileMode0600(t *testing.T, path string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		return
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("file %s mode = %04o, want 0600", path, perm)
	}
}

func task003WriteBronzeRaw(t *testing.T, dataDir, kind, shard, matchID string, data []byte) string {
	t.Helper()
	path := storage.New(dataDir).Path(kind, shard, matchID)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

// TestTask003AC1_WorkerLimitsAndDefault verifies AC1 worker pool sizing and CLI flags:
// Expected outcomes:
//   - collector.DefaultWorkers == 2.
//   - Leaving Options.Workers unset (0) runs at most 2 concurrent requests (and achieves 2).
//   - Configuring Workers=1 caps in-flight requests at 1; Workers=3 caps in-flight at 3.
//   - CLI rejects --workers <= 0, non-integer --workers, --timeout <= 0, malformed
//     --timeout, and --max-body-bytes <= 0 with exit 2 and writes nothing.
//   - CLI records effective workers and timeout_ms in summary.json config_redacted.
func TestTask003AC1_WorkerLimitsAndDefault(t *testing.T) {
	if collector.DefaultWorkers != 2 {
		t.Fatalf("DefaultWorkers = %d, want 2", collector.DefaultWorkers)
	}

	poolCases := []struct {
		name        string
		optWorkers  int
		wantWorkers int
		matchCount  int
	}{
		{name: "default_workers_is_2", optWorkers: 0, wantWorkers: 2, matchCount: 6},
		{name: "configured_workers_1", optWorkers: 1, wantWorkers: 1, matchCount: 4},
		{name: "configured_workers_3", optWorkers: 3, wantWorkers: 3, matchCount: 7},
	}

	for _, tc := range poolCases {
		t.Run(tc.name, func(t *testing.T) {
			var inFlight, maxInFlight, matchEntered atomic.Int32
			reachedGate := make(chan struct{})
			releaseGate := make(chan struct{})
			var reachOnce, releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(releaseGate) })

			records := make([]discovery.Record, tc.matchCount)
			matchBodies := map[string][]byte{}
			telBodies := map[string][]byte{}
			for i := 0; i < tc.matchCount; i++ {
				id := fmt.Sprintf("m%d", i+1)
				records[i] = discovery.Record{Shard: "steam", MatchID: id, Source: discovery.SourceIDsFile}
				telURL := fmt.Sprintf("https://example.invalid/tel/%s", id)
				matchBodies["https://api.pubg.com/shards/steam/matches/"+id] = task003MakeMatchJSON("steam", id, telURL)
				telBodies[telURL] = task003MakeTelemetryJSON(10 + i)
			}

			transport := task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				defer inFlight.Add(-1)

				url := req.URL.String()
				if body, ok := matchBodies[url]; ok {
					n := matchEntered.Add(1)
					if int(n) == tc.wantWorkers {
						reachOnce.Do(func() { close(reachedGate) })
					}
					if int(n) <= tc.wantWorkers {
						select {
						case <-releaseGate:
						case <-req.Context().Done():
							return nil, req.Context().Err()
						}
					}
					return task003Resp(req, http.StatusOK, body), nil
				}
				if body, ok := telBodies[url]; ok {
					return task003Resp(req, http.StatusOK, body), nil
				}
				return nil, fmt.Errorf("unexpected URL %s", url)
			})

			dataDir := t.TempDir()
			clock := task003NewFakeClock(time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC))
			type runOut struct {
				report collector.Report
				err    error
			}
			done := make(chan runOut, 1)
			go func() {
				rep, err := collector.Run(context.Background(), records, dataDir, "pool-"+tc.name, collector.Options{
					Transport: transport,
					Clock:     clock,
					Workers:   tc.optWorkers,
					Jitter:    func() time.Duration { return 0 },
				})
				done <- runOut{rep, err}
			}()

			select {
			case <-reachedGate:
				// Hold the gate briefly so any excess worker beyond wantWorkers would enter RoundTrip.
				time.Sleep(25 * time.Millisecond)
				releaseOnce.Do(func() { close(releaseGate) })
			case out := <-done:
				t.Fatalf("collector.Run exited before reaching %d concurrent workers: err=%v summary=%+v", tc.wantWorkers, out.err, out.report.Summary)
			case <-time.After(5 * time.Second):
				releaseOnce.Do(func() { close(releaseGate) })
				t.Fatalf("timed out waiting for %d concurrent workers", tc.wantWorkers)
			}

			out := <-done
			if out.err != nil {
				t.Fatalf("collector.Run failed: %v", out.err)
			}
			if got := int(maxInFlight.Load()); got != tc.wantWorkers {
				t.Errorf("max concurrent requests = %d, want %d", got, tc.wantWorkers)
			}
			if out.report.Summary.Config.Workers != tc.wantWorkers {
				t.Errorf("summary config workers = %d, want %d", out.report.Summary.Config.Workers, tc.wantWorkers)
			}
			if out.report.Summary.Complete != tc.matchCount {
				t.Errorf("complete = %d, want %d", out.report.Summary.Complete, tc.matchCount)
			}
			task003AssertSummaryBalanced(t, out.report.Summary)
		})
	}

	t.Run("cli_workers_and_timeout_flags", func(t *testing.T) {
		tmp := t.TempDir()
		emptySnap := writeFixtureFile(t, tmp, "empty.jsonl", "")

		badCases := []struct {
			name string
			args []string
		}{
			{"workers_zero", []string{"--workers", "0"}},
			{"workers_negative", []string{"--workers", "-3"}},
			{"workers_non_int", []string{"--workers", "two"}},
			{"timeout_zero", []string{"--timeout", "0s"}},
			{"timeout_negative", []string{"--timeout", "-5s"}},
			{"timeout_invalid", []string{"--timeout", "notaduration"}},
			{"max_body_zero", []string{"--max-body-bytes", "0"}},
			{"max_body_negative", []string{"--max-body-bytes", "-1"}},
		}
		for _, bc := range badCases {
			t.Run(bc.name, func(t *testing.T) {
				dataDir := filepath.Join(t.TempDir(), "data")
				args := append([]string{"collect", "--snapshot", emptySnap, "--data-dir", dataDir, "--run-id", "bad-" + bc.name}, bc.args...)
				res := runCollector(t, tmp, task003BrokenProxyEnv(), args...)
				if res.ExitCode != 2 {
					t.Errorf("exit=%d, want 2; stderr=%q", res.ExitCode, res.Stderr)
				}
				if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
					t.Errorf("dataDir created on invalid flags: %v", err)
				}
			})
		}

		// Default CLI flags record workers=2, timeout_ms=60000.
		dataDir := filepath.Join(t.TempDir(), "data")
		resDefault := runCollector(t, tmp, task003BrokenProxyEnv(),
			"collect", "--snapshot", emptySnap, "--data-dir", dataDir, "--run-id", "cli-defaults",
		)
		if resDefault.ExitCode != 0 {
			t.Fatalf("default empty collect failed: exit=%d stderr=%q", resDefault.ExitCode, resDefault.Stderr)
		}
		sumDefault := task003ReadSummary(t, dataDir, "cli-defaults")
		if sumDefault.Config.Workers != 2 || sumDefault.Config.TimeoutMS != 60000 {
			t.Errorf("default CLI config = %+v, want workers=2 timeout_ms=60000", sumDefault.Config)
		}

		// Explicit CLI flags record configured values.
		resCustom := runCollector(t, tmp, task003BrokenProxyEnv(),
			"collect", "--snapshot", emptySnap, "--data-dir", dataDir, "--run-id", "cli-custom",
			"--workers", "4", "--timeout", "15s",
		)
		if resCustom.ExitCode != 0 {
			t.Fatalf("custom empty collect failed: exit=%d stderr=%q", resCustom.ExitCode, resCustom.Stderr)
		}
		sumCustom := task003ReadSummary(t, dataDir, "cli-custom")
		if sumCustom.Config.Workers != 4 || sumCustom.Config.TimeoutMS != 15000 {
			t.Errorf("custom CLI config = %+v, want workers=4 timeout_ms=15000", sumCustom.Config)
		}
	})
}

// TestTask003AC1_FakeClockQuotaAndSamplesLimiter verifies AC1 & Q3 quota and key isolation:
// Expected outcomes:
//   - Missing rate-limit headers enforce local sliding window of 10 requests per 60s
//     (calls 1..10 do not sleep; call 11 sleeps exactly 60s).
//   - Server-reported lower X-RateLimit-Limit (3) caps below 10 (call 4 sleeps 60s).
//   - Server-reported higher X-RateLimit-Limit (50) never exceeds local cap of 10.
//   - X-RateLimit-Remaining: 0 with future X-RateLimit-Reset waits until exact reset time;
//     without usable reset waits full 60s window.
//   - Out-of-order responses arriving late with Remaining=3/Reset=20s after Remaining=0/Reset=60s
//     never reopen quota early; next GET waits full 60s (tested on Limiter and Samples).
//   - Context cancel during quota sleep stops immediately without issuing the blocked GET.
//   - Match and telemetry CDN requests (including redirects) never receive Authorization
//     even when PUBG_API_KEY is set in env.
func TestTask003AC1_FakeClockQuotaAndSamplesLimiter(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	t.Run("local_default_10_per_60s_when_headers_missing", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		var calls int
		s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
			Clock: clock,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				if got := req.Header.Get("Authorization"); got != "Bearer "+task003FakeAPIKey {
					t.Errorf("samples call %d missing expected Bearer auth", calls)
				}
				return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m1")), nil
			}),
		})
		if err != nil {
			t.Fatalf("NewSamples: %v", err)
		}
		for i := 0; i < 10; i++ {
			if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
				t.Fatalf("call %d failed: %v", i+1, err)
			}
		}
		if sleeps := clock.Sleeps(); len(sleeps) != 0 {
			t.Fatalf("unexpected sleeps for first 10 calls: %v", sleeps)
		}
		if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
			t.Fatalf("call 11 failed: %v", err)
		}
		if calls != 11 {
			t.Errorf("calls = %d, want 11", calls)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{time.Minute}) {
			t.Errorf("sleeps = %v, want [1m0s]", clock.Sleeps())
		}
	})

	t.Run("server_lower_limit_and_higher_limit_cap", func(t *testing.T) {
		// Lower server limit (3) overrides local 10.
		clockLow := task003NewFakeClock(t0)
		sLow, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
			Clock: clockLow,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m1"), "X-RateLimit-Limit", "3"), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 3; i++ {
			if _, err := sLow.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
				t.Fatal(err)
			}
		}
		if len(clockLow.Sleeps()) != 0 {
			t.Fatalf("unexpected sleeps in first 3 calls: %v", clockLow.Sleeps())
		}
		if _, err := sLow.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(clockLow.Sleeps(), []time.Duration{time.Minute}) {
			t.Errorf("lower server limit sleeps = %v, want [1m0s]", clockLow.Sleeps())
		}

		// Higher server limit (50) must NOT exceed configured local 10.
		clockHigh := task003NewFakeClock(t0)
		sHigh, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
			Clock: clockHigh,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m1"), "X-RateLimit-Limit", "50"), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 11; i++ {
			if _, err := sHigh.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
				t.Fatal(err)
			}
		}
		if !reflect.DeepEqual(clockHigh.Sleeps(), []time.Duration{time.Minute}) {
			t.Errorf("higher server limit sleeps = %v, want [1m0s] (must stay capped at 10)", clockHigh.Sleeps())
		}
	})

	t.Run("remaining_zero_waits_for_reset_or_window", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		resetAt := t0.Add(25 * time.Second)
		call := 0
		s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
			Clock: clock,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				call++
				if call == 1 {
					return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m1"),
						"X-RateLimit-Limit", "10",
						"X-RateLimit-Remaining", "0",
						"X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10),
					), nil
				}
				return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m2"),
					"X-RateLimit-Remaining", "0", // missing reset header -> fallback to full window
				), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
			t.Fatal(err)
		}
		wantSleeps := []time.Duration{25 * time.Second, time.Minute}
		if !reflect.DeepEqual(clock.Sleeps(), wantSleeps) {
			t.Errorf("sleeps = %v, want %v", clock.Sleeps(), wantSleeps)
		}
		if !clock.Now().Equal(t0.Add(85 * time.Second)) {
			t.Errorf("clock now = %v, want %v", clock.Now(), t0.Add(85*time.Second))
		}
	})

	t.Run("out_of_order_responses_never_reopen_exhausted_quota_early", func(t *testing.T) {
		// 1) Direct limiter test: remaining=0/reset=60s followed by stale remaining=3/reset=20s,
		//    stale remaining=5/reset=60s, and header without reset must still block until +60s.
		clock := task003NewFakeClock(t0)
		lim := limiter.New(10, time.Minute, clock)
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("first Wait: %v", err)
		}
		hExhausted := http.Header{}
		hExhausted.Set("X-RateLimit-Remaining", "0")
		hExhausted.Set("X-RateLimit-Reset", strconv.FormatInt(t0.Add(60*time.Second).Unix(), 10))
		lim.Observe(hExhausted)

		hLateEarlierReset := http.Header{}
		hLateEarlierReset.Set("X-RateLimit-Remaining", "3")
		hLateEarlierReset.Set("X-RateLimit-Reset", strconv.FormatInt(t0.Add(20*time.Second).Unix(), 10))
		lim.Observe(hLateEarlierReset)

		hLateSameReset := http.Header{}
		hLateSameReset.Set("X-RateLimit-Remaining", "5")
		hLateSameReset.Set("X-RateLimit-Reset", strconv.FormatInt(t0.Add(60*time.Second).Unix(), 10))
		lim.Observe(hLateSameReset)

		hLateNoReset := http.Header{}
		hLateNoReset.Set("X-RateLimit-Remaining", "4")
		lim.Observe(hLateNoReset)

		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("second Wait: %v", err)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{60 * time.Second}) {
			t.Errorf("limiter sleeps = %v, want [1m0s] (late response must not reopen quota)", clock.Sleeps())
		}
		if !clock.Now().Equal(t0.Add(60 * time.Second)) {
			t.Errorf("limiter clock now = %v, want %v", clock.Now(), t0.Add(60*time.Second))
		}

		// 2) End-to-end concurrent Samples test: req2 finishes first with remaining=0/reset=60s,
		//    req1 finishes late with remaining=3/reset=20s, then req3 must NOT GET before t0+60s.
		sClock := task003NewFakeClock(t0)
		req1Entered := make(chan struct{})
		releaseReq1 := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(releaseReq1) })

		var callSeq atomic.Int32
		var req3TimeNano atomic.Int64
		s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
			Clock: sClock,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				n := callSeq.Add(1)
				switch n {
				case 1:
					close(req1Entered)
					<-releaseReq1
					return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m1"),
						"X-RateLimit-Remaining", "3",
						"X-RateLimit-Reset", strconv.FormatInt(t0.Add(20*time.Second).Unix(), 10),
					), nil
				case 2:
					return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m2"),
						"X-RateLimit-Remaining", "0",
						"X-RateLimit-Reset", strconv.FormatInt(t0.Add(60*time.Second).Unix(), 10),
					), nil
				case 3:
					req3TimeNano.Store(sClock.Now().UnixNano())
					return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m3")), nil
				default:
					return nil, fmt.Errorf("unexpected call %d", n)
				}
			}),
		})
		if err != nil {
			t.Fatalf("NewSamples: %v", err)
		}

		req1Err := make(chan error, 1)
		go func() {
			_, err := s.MatchIDs(context.Background(), "steam", time.Time{})
			req1Err <- err
		}()

		select {
		case <-req1Entered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for req1 to enter transport")
		}

		// req2 completes first and reports exhausted quota until t0+60s.
		if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
			t.Fatalf("req2 failed: %v", err)
		}

		// Now let stale req1 finish with remaining=3/reset=20s.
		releaseOnce.Do(func() { close(releaseReq1) })
		if err := <-req1Err; err != nil {
			t.Fatalf("req1 failed: %v", err)
		}

		// req3 must wait full 60s and never issue an early GET.
		if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
			t.Fatalf("req3 failed: %v", err)
		}
		gotReq3At := time.Unix(0, req3TimeNano.Load()).UTC()
		if !gotReq3At.Equal(t0.Add(60 * time.Second)) {
			t.Errorf("req3 GET sent at %v, want %v (no early GET)", gotReq3At, t0.Add(60*time.Second))
		}
		if !reflect.DeepEqual(sClock.Sleeps(), []time.Duration{60 * time.Second}) {
			t.Errorf("samples sleeps = %v, want [1m0s]", sClock.Sleeps())
		}
	})

	t.Run("cancel_during_quota_wait", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		sleepStarted := make(chan time.Duration, 1)
		clock.onSleep = func(ctx context.Context, d time.Duration) error {
			sleepStarted <- d
			<-ctx.Done()
			return ctx.Err()
		}
		lim := limiter.New(1, time.Minute, clock)
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("first Wait: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- lim.Wait(ctx)
		}()
		select {
		case d := <-sleepStarted:
			if d != time.Minute {
				t.Errorf("quota wait duration = %v, want 1m0s", d)
			}
			cancel()
		case <-time.After(5 * time.Second):
			cancel()
			t.Fatal("timed out waiting for limiter sleep")
		}
		if err := <-errCh; !errors.Is(err, context.Canceled) {
			t.Errorf("Wait err = %v, want context.Canceled", err)
		}
	})

	t.Run("no_api_key_sent_to_match_or_cdn_or_redirect", func(t *testing.T) {
		t.Setenv("PUBG_API_KEY", task003FakeAPIKey)
		var mu sync.Mutex
		var seen []string
		transport := task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			mu.Lock()
			seen = append(seen, req.URL.String())
			mu.Unlock()
			if auth := req.Header.Get("Authorization"); auth != "" {
				t.Errorf("Authorization header sent to %s", req.URL.String())
			}
			switch req.URL.String() {
			case "https://api.pubg.com/shards/steam/matches/m1":
				return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m1", "https://cdn.example.invalid/hop1")), nil
			case "https://cdn.example.invalid/hop1":
				return task003Resp(req, http.StatusFound, nil, "Location", "https://cdn2.example.invalid/final"), nil
			case "https://cdn2.example.invalid/final":
				if ref := req.Header.Get("Referer"); ref != "" {
					t.Errorf("Referer forwarded across redirect: %q", ref)
				}
				return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(10)), nil
			default:
				return nil, fmt.Errorf("unexpected URL %s", req.URL.String())
			}
		})
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, t.TempDir(), "no-cdn-auth", collector.Options{
			Transport: transport,
			Clock:     task003NewFakeClock(t0),
		})
		if err != nil || rep.Summary.Complete != 1 {
			t.Fatalf("Run failed: err=%v summary=%+v", err, rep.Summary)
		}
		wantSeen := []string{
			"https://api.pubg.com/shards/steam/matches/m1",
			"https://cdn.example.invalid/hop1",
			"https://cdn2.example.invalid/final",
		}
		if !reflect.DeepEqual(seen, wantSeen) {
			t.Errorf("requests = %v, want %v", seen, wantSeen)
		}
	})
}

// TestTask003AC1_InFlightQuotaAccountingAndOutOfOrderSafety verifies AC1 & Q3 (C003-07):
// Expected outcomes:
//   - When two GET Samples requests A and B are both granted permits, A returns
//     X-RateLimit-Remaining: 1 and X-RateLimit-Reset: t0+30s while B is still in-flight,
//     B has already consumed the last uncounted slot: request C MUST NOT be sent before
//     reset (t0+30s) and MUST wait 30s on the fake clock.
//   - Boundary: when A and B are in-flight and A returns Remaining: 2, Reset: t0+30s,
//     one additional request C (effective remaining = 2 - 1 = 1) proceeds immediately at t0,
//     while request D (effective remaining = 0) MUST wait until t0+30s.
//   - Counterexample: when A and B are in-flight and B ends first without rate-limit headers
//     (e.g. network error or 500 -> Observe(nil)) before A returns Remaining: 1, Reset: t0+30s,
//     B's uncounted consumption is still deducted so C MUST wait until t0+30s.
//   - Out-of-order response preservation: if a late concurrent response arrives out-of-order
//     with higher Remaining (same reset or earlier reset), quota MUST NOT reopen before the
//     active reset deadline.
//   - Verified both directly against limiter.Limiter and end-to-end with concurrent
//     collector.Samples requests on a fake clock.
func TestTask003AC1_InFlightQuotaAccountingAndOutOfOrderSafety(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 12, 15, 0, 0, time.UTC)

	t.Run("limiter_inflight_consumes_last_remaining_slot_until_reset", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		lim := limiter.New(10, time.Minute, clock)

		// Grant A and B; both are now in-flight.
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait A: %v", err)
		}
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait B: %v", err)
		}

		// A finishes reporting remaining=1, reset=t0+30s while B is still in-flight.
		hA := http.Header{}
		hA.Set("X-RateLimit-Remaining", "1")
		hA.Set("X-RateLimit-Reset", strconv.FormatInt(t0.Add(30*time.Second).Unix(), 10))
		lim.Observe(hA)

		// C must NOT be granted before t0+30s while B has not yet been reflected in remaining.
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait C: %v", err)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{30 * time.Second}) {
			t.Errorf("sleeps = %v, want [30s] (in-flight B consumes remaining=1)", clock.Sleeps())
		}
		if !clock.Now().Equal(t0.Add(30 * time.Second)) {
			t.Errorf("clock now = %v, want %v", clock.Now(), t0.Add(30*time.Second))
		}
		lim.Observe(nil)
		lim.Observe(nil)
	})

	t.Run("limiter_inflight_boundary_remaining_2_allows_c_blocks_d", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		lim := limiter.New(10, time.Minute, clock)

		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait A: %v", err)
		}
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait B: %v", err)
		}

		hA := http.Header{}
		hA.Set("X-RateLimit-Remaining", "2")
		hA.Set("X-RateLimit-Reset", strconv.FormatInt(t0.Add(30*time.Second).Unix(), 10))
		lim.Observe(hA)

		// Effective remaining is 2 - 1 (in-flight B) = 1, so C is granted immediately at t0.
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait C: %v", err)
		}
		if len(clock.Sleeps()) != 0 || !clock.Now().Equal(t0) {
			t.Fatalf("C slept unexpectedly: sleeps=%v now=%v", clock.Sleeps(), clock.Now())
		}

		// Now B and C are both in-flight (effective remaining = 0), so D must wait until t0+30s.
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait D: %v", err)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{30 * time.Second}) {
			t.Errorf("sleeps = %v, want [30s]", clock.Sleeps())
		}
		if !clock.Now().Equal(t0.Add(30 * time.Second)) {
			t.Errorf("clock now = %v, want %v", clock.Now(), t0.Add(30*time.Second))
		}
	})

	t.Run("limiter_headerless_completion_while_inflight_still_deducted", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		lim := limiter.New(10, time.Minute, clock)

		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait A: %v", err)
		}
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait B: %v", err)
		}

		// B ends first with no response headers (e.g. dropped connection after server counted it).
		lim.Observe(nil)

		// A ends second with remaining=1, reset=t0+30s; B's uncounted request must still be deducted.
		hA := http.Header{}
		hA.Set("X-RateLimit-Remaining", "1")
		hA.Set("X-RateLimit-Reset", strconv.FormatInt(t0.Add(30*time.Second).Unix(), 10))
		lim.Observe(hA)

		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait C: %v", err)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{30 * time.Second}) {
			t.Errorf("sleeps = %v, want [30s] (lost headerless B must remain accounted)", clock.Sleeps())
		}
		if !clock.Now().Equal(t0.Add(30 * time.Second)) {
			t.Errorf("clock now = %v, want %v", clock.Now(), t0.Add(30*time.Second))
		}
	})

	t.Run("samples_concurrent_inflight_b_blocks_c_until_reset", func(t *testing.T) {
		sClock := task003NewFakeClock(t0)
		cSleepCh := make(chan time.Duration, 2)
		releaseCSleep := make(chan struct{})
		var releaseCSleepOnce sync.Once
		defer releaseCSleepOnce.Do(func() { close(releaseCSleep) })

		sClock.onSleep = func(ctx context.Context, d time.Duration) error {
			cSleepCh <- d
			select {
			case <-releaseCSleep:
				return ctx.Err()
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		aEntered := make(chan struct{})
		bEntered := make(chan struct{})
		cEntered := make(chan struct{})
		releaseA := make(chan struct{})
		releaseB := make(chan struct{})
		var releaseAOnce, releaseBOnce sync.Once
		defer releaseAOnce.Do(func() { close(releaseA) })
		defer releaseBOnce.Do(func() { close(releaseB) })

		var seq atomic.Int32
		var cSentAtNano atomic.Int64
		s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
			Clock: sClock,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				switch n := seq.Add(1); n {
				case 1:
					close(aEntered)
					<-releaseA
					return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m_a"),
						"X-RateLimit-Remaining", "1",
						"X-RateLimit-Reset", strconv.FormatInt(t0.Add(30*time.Second).Unix(), 10),
					), nil
				case 2:
					close(bEntered)
					<-releaseB
					return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m_b"),
						"X-RateLimit-Remaining", "0",
						"X-RateLimit-Reset", strconv.FormatInt(t0.Add(30*time.Second).Unix(), 10),
					), nil
				case 3:
					cSentAtNano.Store(sClock.Now().UnixNano())
					close(cEntered)
					return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m_c")), nil
				default:
					return nil, fmt.Errorf("unexpected samples call %d", n)
				}
			}),
		})
		if err != nil {
			t.Fatalf("NewSamples: %v", err)
		}

		aErrCh := make(chan error, 1)
		bErrCh := make(chan error, 1)
		cErrCh := make(chan error, 1)

		go func() {
			_, err := s.MatchIDs(context.Background(), "steam", time.Time{})
			aErrCh <- err
		}()
		select {
		case <-aEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for req A to enter transport")
		}

		go func() {
			_, err := s.MatchIDs(context.Background(), "steam", time.Time{})
			bErrCh <- err
		}()
		select {
		case <-bEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for req B to enter transport")
		}

		// Both A and B have permits; let A complete with remaining=1, reset=t0+30s while B stays in-flight.
		releaseAOnce.Do(func() { close(releaseA) })
		if err := <-aErrCh; err != nil {
			t.Fatalf("req A failed: %v", err)
		}

		// Launch C while B is still in-flight; C must block until reset (t0+30s) rather than sending immediately.
		go func() {
			_, err := s.MatchIDs(context.Background(), "steam", time.Time{})
			cErrCh <- err
		}()

		select {
		case d := <-cSleepCh:
			if d != 30*time.Second {
				t.Errorf("req C quota wait = %v, want 30s", d)
			}
		case <-cEntered:
			t.Fatalf("req C sent at %v before reset while req B was still in-flight", time.Unix(0, cSentAtNano.Load()).UTC())
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for req C to block on limiter")
		}

		select {
		case <-cEntered:
			t.Fatalf("req C entered transport while still blocked before reset")
		default:
		}

		// Complete B, then advance fake clock to reset t0+30s and wake C.
		releaseBOnce.Do(func() { close(releaseB) })
		if err := <-bErrCh; err != nil {
			t.Fatalf("req B failed: %v", err)
		}

		sClock.Advance(30 * time.Second)
		releaseCSleepOnce.Do(func() { close(releaseCSleep) })

		if err := <-cErrCh; err != nil {
			t.Fatalf("req C failed: %v", err)
		}
		gotCAt := time.Unix(0, cSentAtNano.Load()).UTC()
		if !gotCAt.Equal(t0.Add(30 * time.Second)) {
			t.Errorf("req C GET sent at %v, want %v", gotCAt, t0.Add(30*time.Second))
		}
		if !reflect.DeepEqual(sClock.Sleeps(), []time.Duration{30 * time.Second}) {
			t.Errorf("samples sleeps = %v, want [30s]", sClock.Sleeps())
		}
	})

	t.Run("samples_out_of_order_inflight_responses_never_reopen_quota_early", func(t *testing.T) {
		cases := []struct {
			name         string
			firstHeaders []string
			lateHeaders  []string
			wantSleep    time.Duration
		}{
			{
				name: "late_response_with_higher_remaining_and_earlier_reset",
				firstHeaders: []string{
					"X-RateLimit-Remaining", "1",
					"X-RateLimit-Reset", strconv.FormatInt(t0.Add(30*time.Second).Unix(), 10),
				},
				lateHeaders: []string{
					"X-RateLimit-Remaining", "4",
					"X-RateLimit-Reset", strconv.FormatInt(t0.Add(10*time.Second).Unix(), 10),
				},
				wantSleep: 30 * time.Second,
			},
			{
				name: "late_response_with_higher_remaining_on_same_reset",
				firstHeaders: []string{
					"X-RateLimit-Remaining", "1",
					"X-RateLimit-Reset", strconv.FormatInt(t0.Add(30*time.Second).Unix(), 10),
				},
				lateHeaders: []string{
					"X-RateLimit-Remaining", "3",
					"X-RateLimit-Reset", strconv.FormatInt(t0.Add(30*time.Second).Unix(), 10),
				},
				wantSleep: 30 * time.Second,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				sClock := task003NewFakeClock(t0)
				lateEntered := make(chan struct{})
				firstEntered := make(chan struct{})
				releaseLate := make(chan struct{})
				releaseFirst := make(chan struct{})
				var lateOnce, firstOnce sync.Once
				defer lateOnce.Do(func() { close(releaseLate) })
				defer firstOnce.Do(func() { close(releaseFirst) })

				var seq atomic.Int32
				var reqCTimeNano atomic.Int64
				s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
					Clock: sClock,
					Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						switch n := seq.Add(1); n {
						case 1:
							close(lateEntered)
							<-releaseLate
							return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m1"), tc.lateHeaders...), nil
						case 2:
							close(firstEntered)
							<-releaseFirst
							return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m2"), tc.firstHeaders...), nil
						case 3:
							reqCTimeNano.Store(sClock.Now().UnixNano())
							return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m3")), nil
						default:
							return nil, fmt.Errorf("unexpected call %d", n)
						}
					}),
				})
				if err != nil {
					t.Fatalf("NewSamples: %v", err)
				}

				lateErr := make(chan error, 1)
				firstErr := make(chan error, 1)
				go func() {
					_, err := s.MatchIDs(context.Background(), "steam", time.Time{})
					lateErr <- err
				}()
				select {
				case <-lateEntered:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for late req to enter transport")
				}

				go func() {
					_, err := s.MatchIDs(context.Background(), "steam", time.Time{})
					firstErr <- err
				}()
				select {
				case <-firstEntered:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for first req to enter transport")
				}

				// Second request finishes first while first request is still in-flight.
				firstOnce.Do(func() { close(releaseFirst) })
				if err := <-firstErr; err != nil {
					t.Fatalf("first req failed: %v", err)
				}

				// Stale first request finishes late out-of-order with higher remaining.
				lateOnce.Do(func() { close(releaseLate) })
				if err := <-lateErr; err != nil {
					t.Fatalf("late req failed: %v", err)
				}

				// Third request must still respect the t0+30s reset and never send early.
				if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
					t.Fatalf("req C failed: %v", err)
				}
				gotAt := time.Unix(0, reqCTimeNano.Load()).UTC()
				if !gotAt.Equal(t0.Add(tc.wantSleep)) {
					t.Errorf("req C sent at %v, want %v (out-of-order response must not reopen quota)", gotAt, t0.Add(tc.wantSleep))
				}
				if !reflect.DeepEqual(sClock.Sleeps(), []time.Duration{tc.wantSleep}) {
					t.Errorf("sleeps = %v, want [%v]", sClock.Sleeps(), tc.wantSleep)
				}
			})
		}
	})
}

// TestTask003AC1_SharedLimiter429CooldownAcrossRequests verifies AC1 & Q3 (C003-08):
// Expected outcomes:
//   - When Samples request A receives HTTP 429 with Retry-After=30 and missing
//     X-RateLimit-Remaining and X-RateLimit-Reset, independent request B sharing the same
//     Samples client MUST NOT be sent immediately while A waits; B must honor the shared
//     limiter cooldown until t0+30s.
//   - Even if request A is canceled (during backoff OR before retry sleep check) or exhausts
//     all 3 retry attempts on 429, the shared limiter deadline is updated immediately upon
//     receiving 429 so independent request B still honors the cooldown.
//   - The shared limiter enforces the later of valid Retry-After (delta seconds or HTTP-date)
//     and X-RateLimit-Reset, defaults to 60s when neither is usable, and never shortens an
//     active block when a later 429 reports an earlier deadline.
func TestTask003AC1_SharedLimiter429CooldownAcrossRequests(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 12, 20, 0, 0, time.UTC)

	t.Run("concurrent_request_b_waits_for_shared_429_cooldown_while_a_backs_off", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		sleepCh := make(chan time.Duration, 4)
		releaseSleeps := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(releaseSleeps) })

		clock.onSleep = func(ctx context.Context, d time.Duration) error {
			sleepCh <- d
			select {
			case <-releaseSleeps:
				return ctx.Err()
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		var aCalls, bCalls atomic.Int32
		var aRetryAtNano, bSentAtNano atomic.Int64
		bEntered := make(chan struct{})
		var bEnteredOnce sync.Once

		s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
			Clock: clock,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if strings.Contains(req.URL.Path, "/shards/steam/") {
					if aCalls.Add(1) == 1 {
						return task003Resp(req, http.StatusTooManyRequests, nil, "Retry-After", "30"), nil
					}
					aRetryAtNano.Store(clock.Now().UnixNano())
					return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m_a")), nil
				}
				if strings.Contains(req.URL.Path, "/shards/kakao/") {
					bCalls.Add(1)
					bSentAtNano.Store(clock.Now().UnixNano())
					bEnteredOnce.Do(func() { close(bEntered) })
					return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m_b")), nil
				}
				return nil, fmt.Errorf("unexpected URL %s", req.URL.String())
			}),
		})
		if err != nil {
			t.Fatalf("NewSamples: %v", err)
		}

		type out struct {
			ids []string
			err error
		}
		aDone := make(chan out, 1)
		bDone := make(chan out, 1)

		go func() {
			ids, err := s.MatchIDs(context.Background(), "steam", time.Time{})
			aDone <- out{ids, err}
		}()

		// Wait until A has received 429 and parked in backoff sleep (fake clock is still t0).
		select {
		case d := <-sleepCh:
			if d != 30*time.Second {
				t.Errorf("req A 429 sleep = %v, want 30s", d)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for req A 429 sleep")
		}

		// Launch independent request B on the same Samples client while A is sleeping at t0.
		go func() {
			ids, err := s.MatchIDs(context.Background(), "kakao", time.Time{})
			bDone <- out{ids, err}
		}()

		select {
		case d := <-sleepCh:
			if d != 30*time.Second {
				t.Errorf("req B shared limiter wait = %v, want 30s", d)
			}
		case <-bEntered:
			t.Fatalf("independent req B bypassed shared 429 cooldown and sent GET at %v", time.Unix(0, bSentAtNano.Load()).UTC())
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for req B to block on shared 429 cooldown")
		}

		select {
		case <-bEntered:
			t.Fatalf("req B entered transport before shared 429 cooldown expired")
		default:
		}

		// Advance clock to t0+30s and wake both A (retry) and B (first attempt).
		clock.Advance(30 * time.Second)
		releaseOnce.Do(func() { close(releaseSleeps) })

		resA := <-aDone
		resB := <-bDone
		if resA.err != nil || !reflect.DeepEqual(resA.ids, []string{"m_a"}) {
			t.Errorf("req A result = (%v, %v), want ([m_a], nil)", resA.ids, resA.err)
		}
		if resB.err != nil || !reflect.DeepEqual(resB.ids, []string{"m_b"}) {
			t.Errorf("req B result = (%v, %v), want ([m_b], nil)", resB.ids, resB.err)
		}
		if aCalls.Load() != 2 || bCalls.Load() != 1 {
			t.Errorf("calls = (A=%d, B=%d), want (2, 1)", aCalls.Load(), bCalls.Load())
		}
		wantAt := t0.Add(30 * time.Second)
		if got := time.Unix(0, aRetryAtNano.Load()).UTC(); !got.Equal(wantAt) {
			t.Errorf("req A retry sent at %v, want %v", got, wantAt)
		}
		if got := time.Unix(0, bSentAtNano.Load()).UTC(); !got.Equal(wantAt) {
			t.Errorf("req B sent at %v, want %v", got, wantAt)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{30 * time.Second, 30 * time.Second}) {
			t.Errorf("sleeps = %v, want [30s 30s]", clock.Sleeps())
		}
	})

	t.Run("canceled_request_a_still_enforces_429_cooldown_on_request_b", func(t *testing.T) {
		t.Run("cancel_during_429_backoff", func(t *testing.T) {
			clock := task003NewFakeClock(t0)
			ctxA, cancelA := context.WithCancel(context.Background())
			defer cancelA()

			var sleepSeq atomic.Int32
			clock.onSleep = func(ctx context.Context, d time.Duration) error {
				if sleepSeq.Add(1) == 1 {
					// Cancel A immediately without advancing fake clock.
					cancelA()
					return ctx.Err()
				}
				if d > 0 {
					clock.Advance(d)
				}
				return ctx.Err()
			}

			var aCalls, bCalls atomic.Int32
			var bSentAtNano atomic.Int64
			s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
				Clock: clock,
				Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					if strings.Contains(req.URL.Path, "/shards/steam/") {
						aCalls.Add(1)
						return task003Resp(req, http.StatusTooManyRequests, nil, "Retry-After", "30"), nil
					}
					bCalls.Add(1)
					bSentAtNano.Store(clock.Now().UnixNano())
					return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m_b")), nil
				}),
			})
			if err != nil {
				t.Fatalf("NewSamples: %v", err)
			}

			if _, err := s.MatchIDs(ctxA, "steam", time.Time{}); !errors.Is(err, context.Canceled) {
				t.Fatalf("req A err = %v, want context.Canceled", err)
			}
			if aCalls.Load() != 1 || !clock.Now().Equal(t0) {
				t.Fatalf("after canceled A: calls=%d now=%v, want 1 call at %v", aCalls.Load(), clock.Now(), t0)
			}

			// Independent B on the same client must wait 30s until t0+30s.
			ids, err := s.MatchIDs(context.Background(), "kakao", time.Time{})
			if err != nil || !reflect.DeepEqual(ids, []string{"m_b"}) {
				t.Fatalf("req B = (%v, %v), want ([m_b], nil)", ids, err)
			}
			if bCalls.Load() != 1 {
				t.Errorf("req B calls = %d, want 1", bCalls.Load())
			}
			if got := time.Unix(0, bSentAtNano.Load()).UTC(); !got.Equal(t0.Add(30 * time.Second)) {
				t.Errorf("req B sent at %v, want %v", got, t0.Add(30*time.Second))
			}
			if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{30 * time.Second, 30 * time.Second}) {
				t.Errorf("sleeps = %v, want [30s 30s]", clock.Sleeps())
			}
		})

		t.Run("cancel_before_retry_sleep_check", func(t *testing.T) {
			clock := task003NewFakeClock(t0)
			ctxA, cancelA := context.WithCancel(context.Background())
			defer cancelA()

			var aCalls, bCalls atomic.Int32
			var bSentAtNano atomic.Int64
			s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
				Clock: clock,
				Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					if strings.Contains(req.URL.Path, "/shards/steam/") {
						aCalls.Add(1)
						// Cancel A's context as the 429 response returns, before retrier checks ctx.Err().
						cancelA()
						return task003Resp(req, http.StatusTooManyRequests, nil, "Retry-After", "30"), nil
					}
					bCalls.Add(1)
					bSentAtNano.Store(clock.Now().UnixNano())
					return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m_b")), nil
				}),
			})
			if err != nil {
				t.Fatalf("NewSamples: %v", err)
			}

			if _, err := s.MatchIDs(ctxA, "steam", time.Time{}); !errors.Is(err, context.Canceled) {
				t.Fatalf("req A err = %v, want context.Canceled", err)
			}
			if aCalls.Load() != 1 || len(clock.Sleeps()) != 0 || !clock.Now().Equal(t0) {
				t.Fatalf("after canceled A: calls=%d sleeps=%v now=%v, want 1 call, 0 sleeps at %v", aCalls.Load(), clock.Sleeps(), clock.Now(), t0)
			}

			// Independent B must still observe the shared 30s cooldown set before A's cancel check.
			ids, err := s.MatchIDs(context.Background(), "kakao", time.Time{})
			if err != nil || !reflect.DeepEqual(ids, []string{"m_b"}) {
				t.Fatalf("req B = (%v, %v), want ([m_b], nil)", ids, err)
			}
			if bCalls.Load() != 1 {
				t.Errorf("req B calls = %d, want 1", bCalls.Load())
			}
			if got := time.Unix(0, bSentAtNano.Load()).UTC(); !got.Equal(t0.Add(30 * time.Second)) {
				t.Errorf("req B sent at %v, want %v", got, t0.Add(30*time.Second))
			}
			if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{30 * time.Second}) {
				t.Errorf("sleeps = %v, want [30s]", clock.Sleeps())
			}
		})
	})

	t.Run("exhausted_429_retries_still_enforces_final_cooldown_on_request_b", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		var aCalls, bCalls atomic.Int32
		var bSentAtNano atomic.Int64

		s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
			Clock: clock,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if strings.Contains(req.URL.Path, "/shards/steam/") {
					n := aCalls.Add(1)
					if n < 3 {
						return task003Resp(req, http.StatusTooManyRequests, nil, "Retry-After", "5"), nil
					}
					// Final attempt (3rd) returns 429 with Retry-After=40; A will not sleep itself.
					return task003Resp(req, http.StatusTooManyRequests, nil, "Retry-After", "40"), nil
				}
				bCalls.Add(1)
				bSentAtNano.Store(clock.Now().UnixNano())
				return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m_b")), nil
			}),
		})
		if err != nil {
			t.Fatalf("NewSamples: %v", err)
		}

		_, err = s.MatchIDs(context.Background(), "steam", time.Time{})
		var pe *pubg.Error
		if !errors.As(err, &pe) || pe.Stage != pubg.StageSamples || pe.Reason != pubg.ReasonRateLimited {
			t.Fatalf("req A err = %v, want samples:rate_limited", err)
		}
		if aCalls.Load() != 3 || !clock.Now().Equal(t0.Add(10*time.Second)) {
			t.Fatalf("after exhausted A: calls=%d now=%v, want 3 calls at %v", aCalls.Load(), clock.Now(), t0.Add(10*time.Second))
		}

		// Independent B at t0+10s must honor the 3rd attempt's Retry-After=40s -> sent at t0+50s.
		ids, err := s.MatchIDs(context.Background(), "kakao", time.Time{})
		if err != nil || !reflect.DeepEqual(ids, []string{"m_b"}) {
			t.Fatalf("req B = (%v, %v), want ([m_b], nil)", ids, err)
		}
		if bCalls.Load() != 1 {
			t.Errorf("req B calls = %d, want 1", bCalls.Load())
		}
		if got := time.Unix(0, bSentAtNano.Load()).UTC(); !got.Equal(t0.Add(50 * time.Second)) {
			t.Errorf("req B sent at %v, want %v", got, t0.Add(50*time.Second))
		}
		wantSleeps := []time.Duration{5 * time.Second, 5 * time.Second, 40 * time.Second}
		if !reflect.DeepEqual(clock.Sleeps(), wantSleeps) {
			t.Errorf("sleeps = %v, want %v", clock.Sleeps(), wantSleeps)
		}
	})

	t.Run("shared_429_header_precedence_default_60s_and_monotonic_block", func(t *testing.T) {
		headerCases := []struct {
			name      string
			headers   []string
			wantSleep time.Duration
		}{
			{
				name: "retry_after_later_than_reset",
				headers: []string{
					"Retry-After", "45",
					"X-RateLimit-Reset", strconv.FormatInt(t0.Add(15*time.Second).Unix(), 10),
				},
				wantSleep: 45 * time.Second,
			},
			{
				name: "reset_later_than_retry_after",
				headers: []string{
					"Retry-After", "15",
					"X-RateLimit-Reset", strconv.FormatInt(t0.Add(45*time.Second).Unix(), 10),
				},
				wantSleep: 45 * time.Second,
			},
			{
				name: "http_date_retry_after_later_than_reset",
				headers: []string{
					"Retry-After", t0.Add(35 * time.Second).UTC().Format(http.TimeFormat),
					"X-RateLimit-Reset", strconv.FormatInt(t0.Add(10*time.Second).Unix(), 10),
				},
				wantSleep: 35 * time.Second,
			},
			{
				name:      "missing_both_headers_defaults_to_60s",
				headers:   nil,
				wantSleep: time.Minute,
			},
			{
				name: "past_headers_default_to_60s",
				headers: []string{
					"Retry-After", t0.Add(-15 * time.Second).UTC().Format(http.TimeFormat),
					"X-RateLimit-Reset", strconv.FormatInt(t0.Add(-5*time.Second).Unix(), 10),
				},
				wantSleep: time.Minute,
			},
		}

		for _, tc := range headerCases {
			t.Run(tc.name, func(t *testing.T) {
				clock := task003NewFakeClock(t0)
				ctxA, cancelA := context.WithCancel(context.Background())
				defer cancelA()

				var bSentAtNano atomic.Int64
				s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
					Clock: clock,
					Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						if strings.Contains(req.URL.Path, "/shards/steam/") {
							cancelA()
							return task003Resp(req, http.StatusTooManyRequests, nil, tc.headers...), nil
						}
						bSentAtNano.Store(clock.Now().UnixNano())
						return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m_b")), nil
					}),
				})
				if err != nil {
					t.Fatalf("NewSamples: %v", err)
				}
				if _, err := s.MatchIDs(ctxA, "steam", time.Time{}); !errors.Is(err, context.Canceled) {
					t.Fatalf("req A err = %v, want context.Canceled", err)
				}
				if _, err := s.MatchIDs(context.Background(), "kakao", time.Time{}); err != nil {
					t.Fatalf("req B failed: %v", err)
				}
				if got := time.Unix(0, bSentAtNano.Load()).UTC(); !got.Equal(t0.Add(tc.wantSleep)) {
					t.Errorf("req B sent at %v, want %v", got, t0.Add(tc.wantSleep))
				}
				if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{tc.wantSleep}) {
					t.Errorf("sleeps = %v, want [%v]", clock.Sleeps(), tc.wantSleep)
				}
			})
		}

		// Monotonic block: an earlier 429 deadline must never shorten an active later deadline.
		t.Run("earlier_429_never_shortens_active_longer_block", func(t *testing.T) {
			// Direct limiter check.
			limClock := task003NewFakeClock(t0)
			lim := limiter.New(10, time.Minute, limClock)
			lim.Block(t0.Add(50 * time.Second))
			lim.Block(t0.Add(10 * time.Second))
			if err := lim.Wait(context.Background()); err != nil {
				t.Fatalf("Wait: %v", err)
			}
			if !reflect.DeepEqual(limClock.Sleeps(), []time.Duration{50 * time.Second}) {
				t.Errorf("limiter sleeps = %v, want [50s]", limClock.Sleeps())
			}

			// End-to-end concurrent Samples check: A1 sets Retry-After=50, then A2 sets Retry-After=10.
			sClock := task003NewFakeClock(t0)
			ctxA1, cancelA1 := context.WithCancel(context.Background())
			ctxA2, cancelA2 := context.WithCancel(context.Background())
			defer cancelA1()
			defer cancelA2()

			a1Entered := make(chan struct{})
			a2Entered := make(chan struct{})
			releaseA1 := make(chan struct{})
			releaseA2 := make(chan struct{})
			var a1Once, a2Once sync.Once
			defer a1Once.Do(func() { close(releaseA1) })
			defer a2Once.Do(func() { close(releaseA2) })

			var steamCalls atomic.Int32
			var bSentAtNano atomic.Int64
			s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
				Clock: sClock,
				Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					if strings.Contains(req.URL.Path, "/shards/steam/") {
						if steamCalls.Add(1) == 1 {
							close(a1Entered)
							<-releaseA1
							cancelA1()
							return task003Resp(req, http.StatusTooManyRequests, nil, "Retry-After", "50"), nil
						}
						bSentAtNano.Store(sClock.Now().UnixNano())
						return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m_b")), nil
					}
					close(a2Entered)
					<-releaseA2
					cancelA2()
					return task003Resp(req, http.StatusTooManyRequests, nil, "Retry-After", "10"), nil
				}),
			})
			if err != nil {
				t.Fatalf("NewSamples: %v", err)
			}

			a1Err := make(chan error, 1)
			a2Err := make(chan error, 1)
			go func() {
				_, err := s.MatchIDs(ctxA1, "steam", time.Time{})
				a1Err <- err
			}()
			select {
			case <-a1Entered:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for A1")
			}
			go func() {
				_, err := s.MatchIDs(ctxA2, "kakao", time.Time{})
				a2Err <- err
			}()
			select {
			case <-a2Entered:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for A2")
			}

			a1Once.Do(func() { close(releaseA1) })
			if err := <-a1Err; !errors.Is(err, context.Canceled) {
				t.Fatalf("A1 err = %v, want context.Canceled", err)
			}
			a2Once.Do(func() { close(releaseA2) })
			if err := <-a2Err; !errors.Is(err, context.Canceled) {
				t.Fatalf("A2 err = %v, want context.Canceled", err)
			}

			if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
				t.Fatalf("req B failed: %v", err)
			}
			if got := time.Unix(0, bSentAtNano.Load()).UTC(); !got.Equal(t0.Add(50 * time.Second)) {
				t.Errorf("req B sent at %v, want %v (earlier 429 must not shorten block)", got, t0.Add(50*time.Second))
			}
			if !reflect.DeepEqual(sClock.Sleeps(), []time.Duration{50 * time.Second}) {
				t.Errorf("sleeps = %v, want [50s]", sClock.Sleeps())
			}
		})
	})
}

// TestTask003AC1_StaleHigherLimitPreservesLowestActiveQuota verifies AC1 & Q3 (C003-05):
// Expected outcomes:
//   - After 2 GETs, if a response reports X-RateLimit-Limit: 2 (without X-RateLimit-Remaining)
//     and a stale late response reports X-RateLimit-Limit: 10 (without X-RateLimit-Remaining),
//     the limiter MUST retain the lower active limit of 2 for its active window or reset time
//     and MUST NOT allow a 3rd GET early.
//   - Without an explicit X-RateLimit-Reset header, the 3rd GET waits until the full 60s
//     window expires, then recovers on schedule so subsequent GETs use the newer higher limit.
//   - With an explicit X-RateLimit-Reset header (e.g. +30s), the 3rd GET waits until that
//     exact reset timestamp (not early at t0 or at an earlier stale reset), and recovers on
//     schedule at reset so a 4th GET proceeds without extra delay.
//   - When two responses share the same reset timestamp with different limits (e.g. 2 then 6),
//     the lowest reported limit (2) remains enforced until that reset expires.
//   - Verified both directly against limiter.Limiter and end-to-end with concurrent
//     collector.Samples requests on a fake clock.
func TestTask003AC1_StaleHigherLimitPreservesLowestActiveQuota(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 12, 30, 0, 0, time.UTC)

	t.Run("limiter_window_expiry_without_reset_header", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		lim := limiter.New(10, time.Minute, clock)

		for i := 0; i < 2; i++ {
			if err := lim.Wait(context.Background()); err != nil {
				t.Fatalf("Wait %d: %v", i+1, err)
			}
		}

		// Server reports stricter limit 2 with no remaining/reset headers.
		hLower := http.Header{}
		hLower.Set("X-RateLimit-Limit", "2")
		lim.Observe(hLower)

		// 5s later, stale response arrives reporting limit 10 with no remaining/reset headers.
		clock.Advance(5 * time.Second)
		hStaleHigher := http.Header{}
		hStaleHigher.Set("X-RateLimit-Limit", "10")
		lim.Observe(hStaleHigher)

		// 3rd Wait must NOT open quota early: must wait remaining 55s until t0+60s.
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait 3: %v", err)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{55 * time.Second}) {
			t.Errorf("sleeps = %v, want [55s] (stale limit 10 must not override active limit 2)", clock.Sleeps())
		}
		if !clock.Now().Equal(t0.Add(time.Minute)) {
			t.Errorf("clock now = %v, want %v", clock.Now(), t0.Add(time.Minute))
		}

		// Once the window expires at t0+60s, quota recovers on schedule so a 4th Wait proceeds immediately.
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait 4: %v", err)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{55 * time.Second}) {
			t.Errorf("sleeps after window recovery = %v, want [55s]", clock.Sleeps())
		}
	})

	t.Run("limiter_explicit_reset_expiry_and_lowest_limit_on_same_reset", func(t *testing.T) {
		// Case A: Limit=2 with Reset=t0+30s (missing Remaining), then stale Limit=10 at t0+5s.
		clock := task003NewFakeClock(t0)
		lim := limiter.New(10, time.Minute, clock)
		for i := 0; i < 2; i++ {
			if err := lim.Wait(context.Background()); err != nil {
				t.Fatalf("Wait %d: %v", i+1, err)
			}
		}
		hLower := http.Header{}
		hLower.Set("X-RateLimit-Limit", "2")
		hLower.Set("X-RateLimit-Reset", strconv.FormatInt(t0.Add(30*time.Second).Unix(), 10))
		lim.Observe(hLower)

		clock.Advance(5 * time.Second)
		hStaleHigher := http.Header{}
		hStaleHigher.Set("X-RateLimit-Limit", "10")
		lim.Observe(hStaleHigher)

		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait 3: %v", err)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{25 * time.Second}) {
			t.Errorf("sleeps = %v, want [25s] (must hold limit 2 until reset at t0+30s)", clock.Sleeps())
		}
		if !clock.Now().Equal(t0.Add(30 * time.Second)) {
			t.Errorf("clock now = %v, want %v", clock.Now(), t0.Add(30*time.Second))
		}

		// At t0+30s, the lower limit expires and quota recovers to 10 without additional sleep.
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait 4: %v", err)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{25 * time.Second}) {
			t.Errorf("sleeps after reset recovery = %v, want [25s]", clock.Sleeps())
		}

		// Case B: Limit=2 followed by Limit=6 on the same reset t0+30s keeps the lowest limit (2).
		clockSame := task003NewFakeClock(t0)
		limSame := limiter.New(10, time.Minute, clockSame)
		for i := 0; i < 2; i++ {
			if err := limSame.Wait(context.Background()); err != nil {
				t.Fatalf("same-reset Wait %d: %v", i+1, err)
			}
		}
		resetVal := strconv.FormatInt(t0.Add(30*time.Second).Unix(), 10)
		h2 := http.Header{}
		h2.Set("X-RateLimit-Limit", "2")
		h2.Set("X-RateLimit-Reset", resetVal)
		limSame.Observe(h2)

		h6 := http.Header{}
		h6.Set("X-RateLimit-Limit", "6")
		h6.Set("X-RateLimit-Reset", resetVal)
		limSame.Observe(h6)

		if err := limSame.Wait(context.Background()); err != nil {
			t.Fatalf("same-reset Wait 3: %v", err)
		}
		if !reflect.DeepEqual(clockSame.Sleeps(), []time.Duration{30 * time.Second}) {
			t.Errorf("same-reset sleeps = %v, want [30s]", clockSame.Sleeps())
		}
		if !clockSame.Now().Equal(t0.Add(30 * time.Second)) {
			t.Errorf("same-reset clock now = %v, want %v", clockSame.Now(), t0.Add(30*time.Second))
		}
	})

	t.Run("samples_concurrent_stale_higher_limit_without_remaining", func(t *testing.T) {
		cases := []struct {
			name        string
			req2Headers []string
			req1Headers []string
			wantSleep   time.Duration
		}{
			{
				name:        "missing_reset_waits_full_60s_window",
				req2Headers: []string{"X-RateLimit-Limit", "2"},
				req1Headers: []string{"X-RateLimit-Limit", "10"},
				wantSleep:   time.Minute,
			},
			{
				name: "explicit_reset_waits_until_reset_ignoring_earlier_stale_reset",
				req2Headers: []string{
					"X-RateLimit-Limit", "2",
					"X-RateLimit-Reset", strconv.FormatInt(t0.Add(30*time.Second).Unix(), 10),
				},
				req1Headers: []string{
					"X-RateLimit-Limit", "10",
					"X-RateLimit-Reset", strconv.FormatInt(t0.Add(10*time.Second).Unix(), 10),
				},
				wantSleep: 30 * time.Second,
			},
		}

		for _, sc := range cases {
			t.Run(sc.name, func(t *testing.T) {
				sClock := task003NewFakeClock(t0)
				req1Entered := make(chan struct{})
				releaseReq1 := make(chan struct{})
				var releaseOnce sync.Once
				defer releaseOnce.Do(func() { close(releaseReq1) })

				var callSeq atomic.Int32
				var req3TimeNano, req4TimeNano atomic.Int64
				s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
					Clock: sClock,
					Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						switch n := callSeq.Add(1); n {
						case 1:
							close(req1Entered)
							<-releaseReq1
							return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m1"), sc.req1Headers...), nil
						case 2:
							return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m2"), sc.req2Headers...), nil
						case 3:
							req3TimeNano.Store(sClock.Now().UnixNano())
							return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m3")), nil
						case 4:
							req4TimeNano.Store(sClock.Now().UnixNano())
							return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m4")), nil
						default:
							return nil, fmt.Errorf("unexpected call %d", n)
						}
					}),
				})
				if err != nil {
					t.Fatalf("NewSamples: %v", err)
				}

				req1Err := make(chan error, 1)
				go func() {
					_, err := s.MatchIDs(context.Background(), "steam", time.Time{})
					req1Err <- err
				}()

				select {
				case <-req1Entered:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for req1 to enter transport")
				}

				// req2 finishes first with the stricter limit 2 (no Remaining header).
				if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
					t.Fatalf("req2 failed: %v", err)
				}

				// Stale req1 finishes late with higher limit 10 (no Remaining header).
				releaseOnce.Do(func() { close(releaseReq1) })
				if err := <-req1Err; err != nil {
					t.Fatalf("req1 failed: %v", err)
				}

				// req3 must wait until the lower limit expires (no early GET).
				if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
					t.Fatalf("req3 failed: %v", err)
				}
				// req4 proceeds immediately after recovery on schedule.
				if _, err := s.MatchIDs(context.Background(), "steam", time.Time{}); err != nil {
					t.Fatalf("req4 failed: %v", err)
				}

				wantAt := t0.Add(sc.wantSleep)
				gotReq3At := time.Unix(0, req3TimeNano.Load()).UTC()
				gotReq4At := time.Unix(0, req4TimeNano.Load()).UTC()
				if !gotReq3At.Equal(wantAt) {
					t.Errorf("req3 GET sent at %v, want %v (no early GET)", gotReq3At, wantAt)
				}
				if !gotReq4At.Equal(wantAt) {
					t.Errorf("req4 GET sent at %v, want %v (must recover on schedule)", gotReq4At, wantAt)
				}
				if !reflect.DeepEqual(sClock.Sleeps(), []time.Duration{sc.wantSleep}) {
					t.Errorf("samples sleeps = %v, want [%v]", sClock.Sleeps(), sc.wantSleep)
				}
			})
		}
	})
}

// TestTask003AC1_FakeClock429RetryAfterAndReset verifies AC1 & Q3 HTTP 429 behavior:
// Expected outcomes:
//   - Takes the later of Retry-After (delta seconds or HTTP-date) and X-RateLimit-Reset.
//   - Falls back to 60s when both headers are missing or in the past.
//   - Retries at most 3 attempts total (2 sleeps) before failing with reason=rate_limited.
//   - Fails immediately without sleeping if required wait exceeds 1 hour.
//   - 429 on telemetry retries telemetry only (1 match GET, 2 telemetry GETs).
//   - 429 on Samples respects reset/Retry-After and succeeds on retry.
func TestTask003AC1_FakeClock429RetryAfterAndReset(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	headerCases := []struct {
		name      string
		headers   []string
		wantSleep time.Duration
	}{
		{
			name: "reset_later_than_retry_after",
			headers: []string{
				"Retry-After", "10",
				"X-RateLimit-Reset", strconv.FormatInt(t0.Add(25*time.Second).Unix(), 10),
			},
			wantSleep: 25 * time.Second,
		},
		{
			name: "retry_after_later_than_reset",
			headers: []string{
				"Retry-After", "40",
				"X-RateLimit-Reset", strconv.FormatInt(t0.Add(15*time.Second).Unix(), 10),
			},
			wantSleep: 40 * time.Second,
		},
		{
			name: "http_date_retry_after_later_than_reset",
			headers: []string{
				"Retry-After", t0.Add(35 * time.Second).UTC().Format(http.TimeFormat),
				"X-RateLimit-Reset", strconv.FormatInt(t0.Add(10*time.Second).Unix(), 10),
			},
			wantSleep: 35 * time.Second,
		},
		{
			name:      "missing_headers_defaults_to_60s",
			headers:   nil,
			wantSleep: time.Minute,
		},
		{
			name: "past_headers_default_to_60s",
			headers: []string{
				"Retry-After", t0.Add(-10 * time.Second).UTC().Format(http.TimeFormat),
				"X-RateLimit-Reset", strconv.FormatInt(t0.Add(-5*time.Second).Unix(), 10),
			},
			wantSleep: time.Minute,
		},
	}

	for _, tc := range headerCases {
		t.Run(tc.name, func(t *testing.T) {
			clock := task003NewFakeClock(t0)
			matchCalls, telCalls := 0, 0
			transport := task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls++
					if matchCalls == 1 {
						return task003Resp(req, http.StatusTooManyRequests, nil, tc.headers...), nil
					}
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")), nil
				}
				telCalls++
				return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(10)), nil
			})
			rep, err := collector.Run(context.Background(), []discovery.Record{
				{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			}, t.TempDir(), "r429-"+tc.name, collector.Options{
				Transport: transport,
				Clock:     clock,
				Jitter:    func() time.Duration { return 0 },
			})
			if err != nil {
				t.Fatalf("Run failed: %v", err)
			}
			if matchCalls != 2 || telCalls != 1 {
				t.Errorf("calls = (match %d, tel %d), want (2, 1)", matchCalls, telCalls)
			}
			if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{tc.wantSleep}) {
				t.Errorf("sleeps = %v, want [%v]", clock.Sleeps(), tc.wantSleep)
			}
			if len(rep.Results) != 1 || rep.Results[0].Outcome != pubg.OutcomeComplete || rep.Results[0].Attempts != 2 || rep.Summary.Retries != 1 {
				t.Errorf("unexpected result/summary: res=%+v sum=%+v", rep.Results, rep.Summary)
			}
		})
	}

	t.Run("persistent_429_exhausts_3_attempts", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		calls := 0
		dataDir := t.TempDir()
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "r429-exhaust", collector.Options{
			Clock: clock,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				return task003Resp(req, http.StatusTooManyRequests, nil, "Retry-After", "5"), nil
			}),
		})
		if err != nil {
			t.Fatalf("Run returned fatal error: %v", err)
		}
		if calls != 3 {
			t.Errorf("calls = %d, want 3", calls)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{5 * time.Second, 5 * time.Second}) {
			t.Errorf("sleeps = %v, want [5s 5s]", clock.Sleeps())
		}
		if len(rep.Results) != 1 || rep.Results[0].Outcome != pubg.OutcomeFailed ||
			rep.Results[0].Stage != pubg.StageMatch || rep.Results[0].Reason != pubg.ReasonRateLimited ||
			rep.Results[0].Attempts != 3 || rep.Summary.Retries != 2 {
			t.Errorf("unexpected result/summary: res=%+v sum=%+v", rep.Results, rep.Summary)
		}
	})

	t.Run("429_wait_exceeding_1h_fails_without_sleeping", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		calls := 0
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, t.TempDir(), "r429-long", collector.Options{
			Clock: clock,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				return task003Resp(req, http.StatusTooManyRequests, nil, "Retry-After", "7200"), nil
			}),
		})
		if err != nil {
			t.Fatalf("Run fatal error: %v", err)
		}
		if calls != 1 || len(clock.Sleeps()) != 0 {
			t.Errorf("calls=%d sleeps=%v, want 1 call and 0 sleeps", calls, clock.Sleeps())
		}
		if len(rep.Results) != 1 || rep.Results[0].Reason != pubg.ReasonRateLimited || rep.Results[0].Attempts != 1 {
			t.Errorf("results = %+v, want 1 failed rate_limited attempt", rep.Results)
		}
	})

	t.Run("429_on_telemetry_does_not_refetch_match", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, t.TempDir(), "r429-tel", collector.Options{
			Clock: clock,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls++
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")), nil
				}
				telCalls++
				if telCalls == 1 {
					return task003Resp(req, http.StatusTooManyRequests, nil, "Retry-After", "12"), nil
				}
				return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(10)), nil
			}),
		})
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if matchCalls != 1 || telCalls != 2 {
			t.Errorf("calls = (match %d, tel %d), want (1, 2)", matchCalls, telCalls)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{12 * time.Second}) {
			t.Errorf("sleeps = %v, want [12s]", clock.Sleeps())
		}
		if rep.Summary.Complete != 1 || rep.Summary.Retries != 1 || rep.Results[0].Attempts != 2 {
			t.Errorf("summary=%+v results=%+v", rep.Summary, rep.Results)
		}
	})

	t.Run("429_on_samples_respects_reset_and_recovers", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		calls := 0
		s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
			Clock: clock,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					return task003Resp(req, http.StatusTooManyRequests, nil,
						"Retry-After", "5",
						"X-RateLimit-Remaining", "0",
						"X-RateLimit-Reset", strconv.FormatInt(t0.Add(20*time.Second).Unix(), 10),
					), nil
				}
				return task003Resp(req, http.StatusOK, task003MakeSamplesJSON("m1", "m2")), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		ids, err := s.MatchIDs(context.Background(), "steam", time.Time{})
		if err != nil {
			t.Fatalf("MatchIDs failed: %v", err)
		}
		if calls != 2 || !reflect.DeepEqual(ids, []string{"m1", "m2"}) {
			t.Errorf("calls=%d ids=%v, want 2 calls and [m1 m2]", calls, ids)
		}
		if !reflect.DeepEqual(clock.Sleeps(), []time.Duration{20 * time.Second}) {
			t.Errorf("sleeps = %v, want [20s]", clock.Sleeps())
		}
	})
}

// TestTask003AC1_FakeClock5xxTransientAndPermanentFailures verifies AC1 & Q3 retries:
// Expected outcomes:
//   - Persistent 503 retries up to 3 total attempts with sleeps [1s+jitter, 2s+jitter],
//     fails with stage=match, reason=http_503, and publishes no Bronze files.
//   - Transient 502 -> 500 -> 200 succeeds on attempt 3 with exact sleeps [1s+jitter, 2s+jitter].
//   - Transient network error and truncated body on telemetry retry without re-fetching match.
//   - Default jitter (nil Jitter) produces sleeps in [1s, 1.5s] and [2s, 2.5s].
//   - Permanent failures (Samples 401/403, match 404, missing asset, wrong match ID,
//     invalid JSON, empty telemetry, corrupt gzip, body exceeding MaxBodyBytes plain or
//     gzip-decompressed) never retry (1 attempt, 0 sleeps) and publish no Bronze files.
func TestTask003AC1_FakeClock5xxTransientAndPermanentFailures(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	fixedJitter := func() time.Duration { return 250 * time.Millisecond }
	wantBackoffs := []time.Duration{1250 * time.Millisecond, 2250 * time.Millisecond}

	t.Run("persistent_503_exhausts_3_attempts_with_backoff", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		calls := 0
		dataDir := t.TempDir()
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "r503-persist", collector.Options{
			Clock:  clock,
			Jitter: fixedJitter,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				return task003Resp(req, http.StatusServiceUnavailable, []byte("overloaded")), nil
			}),
		})
		if err != nil {
			t.Fatalf("Run fatal error: %v", err)
		}
		if calls != 3 {
			t.Errorf("calls = %d, want 3", calls)
		}
		if !reflect.DeepEqual(clock.Sleeps(), wantBackoffs) {
			t.Errorf("sleeps = %v, want %v", clock.Sleeps(), wantBackoffs)
		}
		if len(rep.Results) != 1 || rep.Results[0].Outcome != pubg.OutcomeFailed ||
			rep.Results[0].Stage != pubg.StageMatch || rep.Results[0].Reason != "http_503" ||
			rep.Results[0].Attempts != 3 || rep.Summary.Retries != 2 || rep.Summary.FailedByStage[pubg.StageMatch] != 1 {
			t.Errorf("unexpected result/summary: res=%+v sum=%+v", rep.Results, rep.Summary)
		}
		for _, kind := range []string{storage.Matches, storage.Telemetry, storage.Manifests} {
			if _, err := os.Stat(storage.New(dataDir).Path(kind, "steam", "m1")); !os.IsNotExist(err) {
				t.Errorf("unexpected %s file after 503 failure", kind)
			}
		}
	})

	t.Run("default_jitter_stays_within_0_to_500ms", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, t.TempDir(), "r503-jitter", collector.Options{
			Clock: clock, // Jitter nil -> random 0..500ms
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task003Resp(req, http.StatusServiceUnavailable, nil), nil
			}),
		})
		if err != nil || rep.Summary.Failed != 1 {
			t.Fatalf("err=%v summary=%+v", err, rep.Summary)
		}
		sleeps := clock.Sleeps()
		if len(sleeps) != 2 {
			t.Fatalf("sleeps = %v, want 2 entries", sleeps)
		}
		if sleeps[0] < time.Second || sleeps[0] > 1500*time.Millisecond {
			t.Errorf("first backoff = %v, want in [1s, 1.5s]", sleeps[0])
		}
		if sleeps[1] < 2*time.Second || sleeps[1] > 2500*time.Millisecond {
			t.Errorf("second backoff = %v, want in [2s, 2.5s]", sleeps[1])
		}
	})

	t.Run("transient_502_500_200_succeeds_on_third_attempt", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, t.TempDir(), "r5xx-recover", collector.Options{
			Clock:  clock,
			Jitter: fixedJitter,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls++
					switch matchCalls {
					case 1:
						return task003Resp(req, http.StatusBadGateway, nil), nil
					case 2:
						return task003Resp(req, http.StatusInternalServerError, nil), nil
					default:
						return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")), nil
					}
				}
				telCalls++
				return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(10)), nil
			}),
		})
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if matchCalls != 3 || telCalls != 1 {
			t.Errorf("calls = (match %d, tel %d), want (3, 1)", matchCalls, telCalls)
		}
		if !reflect.DeepEqual(clock.Sleeps(), wantBackoffs) {
			t.Errorf("sleeps = %v, want %v", clock.Sleeps(), wantBackoffs)
		}
		if rep.Summary.Complete != 1 || rep.Summary.Retries != 2 || rep.Results[0].Attempts != 3 {
			t.Errorf("summary=%+v results=%+v", rep.Summary, rep.Results)
		}
	})

	t.Run("transient_network_and_truncated_telemetry_retries_without_refetching_match", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, t.TempDir(), "rtel-transient", collector.Options{
			Clock:  clock,
			Jitter: fixedJitter,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls++
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")), nil
				}
				telCalls++
				switch telCalls {
				case 1:
					return nil, errors.New("connection reset by peer")
				case 2:
					resp := task003Resp(req, http.StatusOK, []byte(`[{"_T":"Log`))
					resp.ContentLength = 999 // truncated body
					return resp, nil
				default:
					return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(15)), nil
				}
			}),
		})
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if matchCalls != 1 || telCalls != 3 {
			t.Errorf("calls = (match %d, tel %d), want (1, 3)", matchCalls, telCalls)
		}
		if !reflect.DeepEqual(clock.Sleeps(), wantBackoffs) {
			t.Errorf("sleeps = %v, want %v", clock.Sleeps(), wantBackoffs)
		}
		if rep.Summary.Complete != 1 || rep.Summary.Retries != 2 {
			t.Errorf("summary = %+v", rep.Summary)
		}
	})

	t.Run("permanent_failures_never_retry", func(t *testing.T) {
		// Samples 401 and 403 fail fast without retry or key leak.
		for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
			clock := task003NewFakeClock(t0)
			calls := 0
			s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
				Clock: clock,
				Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					calls++
					return task003Resp(req, status, []byte(`{"errors":[{"title":"denied"}]}`)), nil
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = s.MatchIDs(context.Background(), "steam", time.Time{})
			var pe *pubg.Error
			if !errors.As(err, &pe) || pe.Stage != pubg.StageSamples || pe.Reason != pubg.ReasonUnauthorized {
				t.Errorf("samples %d: err=%v, want samples:unauthorized", status, err)
			}
			if calls != 1 || len(clock.Sleeps()) != 0 {
				t.Errorf("samples %d: calls=%d sleeps=%v, want 1 call and 0 sleeps", status, calls, clock.Sleeps())
			}
			if strings.Contains(err.Error(), task003FakeAPIKey) {
				t.Errorf("samples %d error leaked API key", status)
			}
		}

		badGzip := task003GzipBytes(t, task003MakeTelemetryJSON(10))
		badGzip[len(badGzip)-6] ^= 0xff

		permCases := []struct {
			name        string
			matchStatus int
			matchBody   []byte
			telStatus   int
			telBody     []byte
			telHeaders  []string
			wantStage   string
			wantReason  string
			wantGets    int
		}{
			{
				name:        "match_404_unavailable",
				matchStatus: http.StatusNotFound,
				matchBody:   []byte(`{"errors":[{"title":"Not Found"}]}`),
				wantStage:   pubg.StageMatch,
				wantReason:  pubg.ReasonUnavailable,
				wantGets:    1,
			},
			{
				name:        "match_missing_asset",
				matchStatus: http.StatusOK,
				matchBody:   []byte(`{"data":{"type":"match","id":"m1","attributes":{"shardId":"steam"},"relationships":{"assets":{"data":[]}}},"included":[]}`),
				wantStage:   pubg.StageMatch,
				wantReason:  pubg.ReasonAssetMissing,
				wantGets:    1,
			},
			{
				name:        "match_wrong_id",
				matchStatus: http.StatusOK,
				matchBody:   task003MakeMatchJSON("steam", "m_other", "https://example.invalid/m1"),
				wantStage:   pubg.StageMatch,
				wantReason:  pubg.ReasonIDMismatch,
				wantGets:    1,
			},
			{
				name:        "match_invalid_json",
				matchStatus: http.StatusOK,
				matchBody:   []byte(`{not-json`),
				wantStage:   pubg.StageMatch,
				wantReason:  pubg.ReasonInvalidJSON,
				wantGets:    1,
			},
			{
				name:        "telemetry_empty_array",
				matchStatus: http.StatusOK,
				matchBody:   task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1"),
				telStatus:   http.StatusOK,
				telBody:     []byte(`[]`),
				wantStage:   pubg.StageTelemetry,
				wantReason:  pubg.ReasonTelemetryEmpty,
				wantGets:    2,
			},
			{
				name:        "telemetry_corrupt_gzip",
				matchStatus: http.StatusOK,
				matchBody:   task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1"),
				telStatus:   http.StatusOK,
				telBody:     badGzip,
				telHeaders:  []string{"Content-Encoding", "gzip"},
				wantStage:   pubg.StageTelemetry,
				wantReason:  pubg.ReasonCorrupt,
				wantGets:    2,
			},
		}

		for _, pc := range permCases {
			t.Run(pc.name, func(t *testing.T) {
				clock := task003NewFakeClock(t0)
				gets := 0
				rep, err := collector.Run(context.Background(), []discovery.Record{
					{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
				}, t.TempDir(), "perm-"+pc.name, collector.Options{
					Clock:  clock,
					Jitter: fixedJitter,
					Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						gets++
						if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
							return task003Resp(req, pc.matchStatus, pc.matchBody), nil
						}
						return task003Resp(req, pc.telStatus, pc.telBody, pc.telHeaders...), nil
					}),
				})
				if err != nil {
					t.Fatalf("Run fatal error: %v", err)
				}
				if gets != pc.wantGets || len(clock.Sleeps()) != 0 {
					t.Errorf("gets=%d (want %d), sleeps=%v (want none)", gets, pc.wantGets, clock.Sleeps())
				}
				if len(rep.Results) != 1 || rep.Results[0].Outcome != pubg.OutcomeFailed ||
					rep.Results[0].Stage != pc.wantStage || rep.Results[0].Reason != pc.wantReason ||
					rep.Results[0].Attempts != 1 || rep.Summary.Retries != 0 {
					t.Errorf("got res=%+v sum=%+v, want failed %s:%s attempts=1 retries=0", rep.Results, rep.Summary, pc.wantStage, pc.wantReason)
				}
			})
		}
	})

	t.Run("max_body_bytes_boundary_and_gzip_over_limit_never_retry", func(t *testing.T) {
		const bodyLimit = 1024
		matchRaw := task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")
		baseTel := task003MakeTelemetryJSON(10)
		exactTel := append(append([]byte{}, baseTel...), bytes.Repeat([]byte(" "), bodyLimit-len(baseTel))...)
		overTel := append(append([]byte{}, exactTel...), ' ')
		overGzip := task003GzipBytes(t, overTel)
		if len(overGzip) >= bodyLimit {
			t.Fatalf("compressed test payload (%d) must be smaller than limit (%d)", len(overGzip), bodyLimit)
		}

		sizeCases := []struct {
			name        string
			telBody     []byte
			telHeaders  []string
			wantSuccess bool
		}{
			{name: "exact_limit_plain_succeeds", telBody: exactTel, wantSuccess: true},
			{name: "exact_limit_gzip_succeeds", telBody: task003GzipBytes(t, exactTel), telHeaders: []string{"Content-Encoding", "gzip"}, wantSuccess: true},
			{name: "over_limit_by_1_plain_fails", telBody: overTel, wantSuccess: false},
			{name: "over_limit_by_1_gzip_fails", telBody: overGzip, telHeaders: []string{"Content-Encoding", "gzip"}, wantSuccess: false},
		}

		for _, sc := range sizeCases {
			t.Run(sc.name, func(t *testing.T) {
				clock := task003NewFakeClock(t0)
				dataDir := t.TempDir()
				gets := 0
				rep, err := collector.Run(context.Background(), []discovery.Record{
					{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
				}, dataDir, "size-"+sc.name, collector.Options{
					Clock:        clock,
					Jitter:       fixedJitter,
					MaxBodyBytes: bodyLimit,
					Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						gets++
						if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
							return task003Resp(req, http.StatusOK, matchRaw), nil
						}
						return task003Resp(req, http.StatusOK, sc.telBody, sc.telHeaders...), nil
					}),
				})
				if err != nil {
					t.Fatalf("Run fatal error: %v", err)
				}
				if gets != 2 || len(clock.Sleeps()) != 0 {
					t.Errorf("gets=%d sleeps=%v, want 2 gets and 0 sleeps", gets, clock.Sleeps())
				}
				if sc.wantSuccess {
					if rep.Summary.Complete != 1 || rep.Summary.Failed != 0 {
						t.Errorf("summary = %+v, want complete=1", rep.Summary)
					}
					return
				}
				if len(rep.Results) != 1 || rep.Results[0].Outcome != pubg.OutcomeFailed ||
					rep.Results[0].Stage != pubg.StageTelemetry || rep.Results[0].Reason != pubg.ReasonTooLarge ||
					rep.Results[0].Attempts != 1 {
					t.Errorf("got res=%+v, want failed telemetry:body_too_large attempts=1", rep.Results)
				}
				for _, kind := range []string{storage.Matches, storage.Telemetry, storage.Manifests} {
					if _, err := os.Stat(storage.New(dataDir).Path(kind, "steam", "m1")); !os.IsNotExist(err) {
						t.Errorf("unexpected %s file after body_too_large", kind)
					}
				}
			})
		}
	})
}

// TestTask003AC1_CancelDuringBackoffAndPendingAccounting verifies AC1, AC3 & Q3 cancellation:
// Expected outcomes:
//   - Canceling context during 5xx backoff interrupts sleep promptly without another retry.
//   - Already-completed match stays complete in results.jsonl and Bronze; interrupted and
//     unstarted matches have no result lines and are counted as pending in summary.json.
//   - Canceling during 429 backoff (both collect and Samples) stops promptly with 1 GET.
func TestTask003AC1_CancelDuringBackoffAndPendingAccounting(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	t.Run("cancel_during_5xx_backoff_preserves_complete_and_marks_pending", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		sleepStarted := make(chan time.Duration, 1)
		clock.onSleep = func(ctx context.Context, d time.Duration) error {
			sleepStarted <- d
			<-ctx.Done()
			return ctx.Err()
		}

		var mu sync.Mutex
		gets := map[string]int{}
		transport := task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			url := req.URL.String()
			mu.Lock()
			gets[url]++
			mu.Unlock()
			switch url {
			case "https://api.pubg.com/shards/steam/matches/m1":
				return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")), nil
			case "https://example.invalid/m1":
				return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(10)), nil
			case "https://api.pubg.com/shards/steam/matches/m2":
				return task003Resp(req, http.StatusServiceUnavailable, nil), nil
			default:
				return nil, fmt.Errorf("unexpected URL %s", url)
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		dataDir := t.TempDir()
		records := []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			{Shard: "steam", MatchID: "m2", Source: discovery.SourceIDsFile},
			{Shard: "steam", MatchID: "m3", Source: discovery.SourceIDsFile},
		}
		type out struct {
			rep collector.Report
			err error
		}
		done := make(chan out, 1)
		go func() {
			rep, err := collector.Run(ctx, records, dataDir, "cancel-5xx", collector.Options{
				Transport: transport,
				Clock:     clock,
				Workers:   1,
				Jitter:    func() time.Duration { return 100 * time.Millisecond },
			})
			done <- out{rep, err}
		}()

		select {
		case d := <-sleepStarted:
			if d != 1100*time.Millisecond {
				t.Errorf("backoff sleep = %v, want 1.1s", d)
			}
			cancel()
		case r := <-done:
			t.Fatalf("Run finished before entering backoff sleep: err=%v sum=%+v", r.err, r.rep.Summary)
		case <-time.After(5 * time.Second):
			cancel()
			t.Fatal("timed out waiting for backoff sleep")
		}

		res := <-done
		if !errors.Is(res.err, context.Canceled) {
			t.Errorf("Run err = %v, want context.Canceled", res.err)
		}
		if gets["https://api.pubg.com/shards/steam/matches/m2"] != 1 {
			t.Errorf("m2 match GETs = %d, want 1 (no retry after cancel)", gets["https://api.pubg.com/shards/steam/matches/m2"])
		}
		if gets["https://api.pubg.com/shards/steam/matches/m3"] != 0 {
			t.Errorf("m3 match GETs = %d, want 0 (unstarted)", gets["https://api.pubg.com/shards/steam/matches/m3"])
		}

		sum := task003ReadSummary(t, dataDir, "cancel-5xx")
		task003AssertSummaryBalanced(t, sum)
		if sum.UniqueIDs != 3 || sum.Complete != 1 || sum.Failed != 0 || sum.Skipped != 0 || sum.Pending != 2 || sum.Attempted != 1 {
			t.Errorf("summary = %+v, want unique=3 complete=1 failed=0 skipped=0 pending=2 attempted=1", sum)
		}
		lines := task003ReadResults(t, dataDir, "cancel-5xx")
		if len(lines) != 1 || lines[0].MatchID != "m1" || lines[0].Outcome != pubg.OutcomeComplete {
			t.Errorf("results.jsonl = %+v, want only m1 complete", lines)
		}
	})

	t.Run("cancel_during_429_backoff_collect_and_samples", func(t *testing.T) {
		clock := task003NewFakeClock(t0)
		sleepStarted := make(chan time.Duration, 1)
		clock.onSleep = func(ctx context.Context, d time.Duration) error {
			sleepStarted <- d
			<-ctx.Done()
			return ctx.Err()
		}
		var calls atomic.Int32
		ctx, cancel := context.WithCancel(context.Background())
		dataDir := t.TempDir()
		done := make(chan error, 1)
		go func() {
			_, err := collector.Run(ctx, []discovery.Record{
				{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			}, dataDir, "cancel-429", collector.Options{
				Clock: clock,
				Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					calls.Add(1)
					return task003Resp(req, http.StatusTooManyRequests, nil, "Retry-After", "30"), nil
				}),
			})
			done <- err
		}()
		select {
		case d := <-sleepStarted:
			if d != 30*time.Second {
				t.Errorf("429 sleep = %v, want 30s", d)
			}
			cancel()
		case <-time.After(5 * time.Second):
			cancel()
			t.Fatal("timed out waiting for 429 sleep")
		}
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("collect err = %v, want context.Canceled", err)
		}
		if calls.Load() != 1 {
			t.Errorf("429 calls = %d, want 1", calls.Load())
		}
		sum := task003ReadSummary(t, dataDir, "cancel-429")
		if sum.UniqueIDs != 1 || sum.Pending != 1 || sum.Attempted != 0 {
			t.Errorf("summary = %+v, want unique=1 pending=1 attempted=0", sum)
		}
		if lines := task003ReadResults(t, dataDir, "cancel-429"); len(lines) != 0 {
			t.Errorf("results.jsonl = %+v, want empty", lines)
		}

		// Samples cancel during 429 backoff.
		sClock := task003NewFakeClock(t0)
		sSleep := make(chan time.Duration, 1)
		sClock.onSleep = func(ctx context.Context, d time.Duration) error {
			sSleep <- d
			<-ctx.Done()
			return ctx.Err()
		}
		var sCalls atomic.Int32
		s, err := collector.NewSamples(task003FakeAPIKey, collector.Options{
			Clock: sClock,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				sCalls.Add(1)
				return task003Resp(req, http.StatusTooManyRequests, nil, "Retry-After", "45"), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		sCtx, sCancel := context.WithCancel(context.Background())
		sDone := make(chan error, 1)
		go func() {
			_, err := s.MatchIDs(sCtx, "steam", time.Time{})
			sDone <- err
		}()
		select {
		case d := <-sSleep:
			if d != 45*time.Second {
				t.Errorf("samples 429 sleep = %v, want 45s", d)
			}
			sCancel()
		case <-time.After(5 * time.Second):
			sCancel()
			t.Fatal("timed out waiting for samples 429 sleep")
		}
		if err := <-sDone; !errors.Is(err, context.Canceled) {
			t.Errorf("samples err = %v, want context.Canceled", err)
		}
		if sCalls.Load() != 1 {
			t.Errorf("samples calls = %d, want 1", sCalls.Load())
		}
	})
}

// TestTask003AC2_AtomicWritesManifestLastAndCrashRecovery verifies AC2 & Q4:
// Expected outcomes:
//   - Bronze match, telemetry, and manifest files have 0600 permissions, exact decompressed
//     bytes, valid manifest metadata/SHA-256, status="complete", and zero .tmp-* files.
//   - Crash after match written (missing telemetry & manifest): 0 match GETs, 1 telemetry GET.
//   - Crash before manifest (match + telemetry on disk, no manifest): good match is kept
//     (0 match GETs) while telemetry without link proof MUST be re-fetched via asset link
//     (1 telemetry GET) before writing manifest; subsequent rerun skips with 0 GETs.
//   - Swapped valid telemetry between two matches without manifests MUST NOT be marked
//     complete from filename: 0 match GETs, 2 telemetry GETs, authentic telemetry restored.
//   - Orphan telemetry without match or manifest: re-fetches both match and telemetry.
//   - Failed telemetry download leaves zero Bronze files and zero .tmp-* files.
func TestTask003AC2_AtomicWritesManifestLastAndCrashRecovery(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)
	matchRaw := task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")
	telRaw := task003MakeTelemetryJSON(25)

	t.Run("atomic_files_manifest_schema_and_perms", func(t *testing.T) {
		dataDir := t.TempDir()
		clock := task003NewFakeClock(t0)
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "atomic-1", collector.Options{
			Clock:   clock,
			Version: "v-test-003",
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					return task003Resp(req, http.StatusOK, task003GzipBytes(t, matchRaw), "Content-Encoding", "gzip"), nil
				}
				return task003Resp(req, http.StatusOK, task003GzipBytes(t, telRaw), "Content-Encoding", "gzip"), nil
			}),
		})
		if err != nil || rep.Summary.Complete != 1 {
			t.Fatalf("Run failed: err=%v summary=%+v", err, rep.Summary)
		}

		store := storage.New(dataDir)
		for kind, want := range map[string][]byte{storage.Matches: matchRaw, storage.Telemetry: telRaw} {
			p := store.Path(kind, "steam", "m1")
			got, err := os.ReadFile(p)
			if err != nil {
				t.Fatalf("read %s: %v", kind, err)
			}
			if !bytes.Equal(got, want) {
				t.Errorf("%s bytes mismatch", kind)
			}
			task003AssertFileMode0600(t, p)
		}

		mPath := store.Path(storage.Manifests, "steam", "m1")
		task003AssertFileMode0600(t, mPath)
		mRaw, err := os.ReadFile(mPath)
		if err != nil {
			t.Fatalf("read manifest: %v", err)
		}
		var m storage.Manifest
		if err := json.Unmarshal(mRaw, &m); err != nil {
			t.Fatalf("unmarshal manifest: %v", err)
		}
		if m.SchemaVersion != storage.SchemaVersion || m.Shard != "steam" || m.MatchID != "m1" ||
			m.Status != storage.StatusComplete || m.TelemetryVerification != storage.VerifiedByAssetLink ||
			!m.FetchedAt.Equal(t0) || m.MatchBytes != int64(len(matchRaw)) || m.TelemetryBytes != int64(len(telRaw)) ||
			m.MatchSHA256 != task003SHA256Hex(matchRaw) || m.TelemetrySHA256 != task003SHA256Hex(telRaw) {
			t.Errorf("manifest mismatch: %+v", m)
		}
		task003AssertNoBronzeTemps(t, dataDir, "steam")
	})

	t.Run("crash_after_match_written_fetches_only_telemetry", func(t *testing.T) {
		dataDir := t.TempDir()
		task003WriteBronzeRaw(t, dataDir, storage.Matches, "steam", "m1", matchRaw)

		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "crash-after-match", collector.Options{
			Clock: task003NewFakeClock(t0),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls++
					t.Errorf("good match on disk must not be re-fetched")
					return task003Resp(req, http.StatusOK, matchRaw), nil
				}
				telCalls++
				return task003Resp(req, http.StatusOK, telRaw), nil
			}),
		})
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if matchCalls != 0 || telCalls != 1 {
			t.Errorf("calls = (match %d, tel %d), want (0, 1)", matchCalls, telCalls)
		}
		if rep.Summary.Complete != 1 || rep.Summary.Skipped != 0 || rep.Results[0].Attempts != 1 {
			t.Errorf("summary=%+v results=%+v", rep.Summary, rep.Results)
		}
		if _, ok := storage.New(dataDir).Manifest("steam", "m1"); !ok {
			t.Errorf("expected valid manifest after recovery")
		}
		task003AssertNoBronzeTemps(t, dataDir, "steam")
	})

	t.Run("crash_before_manifest_keeps_good_match_and_refetches_unverified_telemetry", func(t *testing.T) {
		dataDir := t.TempDir()
		task003WriteBronzeRaw(t, dataDir, storage.Matches, "steam", "m1", matchRaw)
		task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m1", telRaw)

		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "crash-no-manifest", collector.Options{
			Clock: task003NewFakeClock(t0),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls++
					return task003Resp(req, http.StatusOK, matchRaw), nil
				}
				if req.URL.String() == "https://example.invalid/m1" {
					telCalls++
					return task003Resp(req, http.StatusOK, telRaw), nil
				}
				return nil, fmt.Errorf("unexpected GET %s", req.URL.String())
			}),
		})
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if matchCalls != 0 || telCalls != 1 {
			t.Errorf("calls = (match %d, tel %d), want (0, 1) when manifest provenance is missing", matchCalls, telCalls)
		}
		if rep.Summary.Complete != 1 || rep.Summary.Skipped != 0 || rep.Results[0].Attempts != 1 {
			t.Errorf("summary=%+v results=%+v, want complete=1 attempts=1", rep.Summary, rep.Results)
		}
		if m, ok := storage.New(dataDir).Manifest("steam", "m1"); !ok ||
			m.SchemaVersion != storage.SchemaVersion || m.TelemetryVerification != storage.VerifiedByAssetLink ||
			m.MatchSHA256 != task003SHA256Hex(matchRaw) || m.TelemetrySHA256 != task003SHA256Hex(telRaw) {
			t.Errorf("manifest missing or invalid after crash recovery: ok=%v m=%+v", ok, m)
		}

		// Subsequent run with new run ID and valid manifest MUST skip with 0 GETs.
		var rerunGets atomic.Int32
		rep2, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "crash-no-manifest-rerun", collector.Options{
			Clock: task003NewFakeClock(t0.Add(time.Minute)),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				rerunGets.Add(1)
				return nil, fmt.Errorf("unexpected rerun GET %s", req.URL.String())
			}),
		})
		if err != nil || rerunGets.Load() != 0 || rep2.Summary.Skipped != 1 || rep2.Summary.Complete != 0 {
			t.Errorf("rerun: err=%v gets=%d sum=%+v, want skipped=1 gets=0", err, rerunGets.Load(), rep2.Summary)
		}
	})

	t.Run("swapped_telemetry_between_matches_without_manifest_replaced", func(t *testing.T) {
		dataDir := t.TempDir()
		m1Match := task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")
		m2Match := task003MakeMatchJSON("steam", "m2", "https://example.invalid/m2")
		m1Tel := task003MakeTelemetryJSON(111)
		m2Tel := task003MakeTelemetryJSON(222)

		// Stage valid matches, but swap valid telemetry payloads across m1 and m2 with no manifests.
		task003WriteBronzeRaw(t, dataDir, storage.Matches, "steam", "m1", m1Match)
		task003WriteBronzeRaw(t, dataDir, storage.Matches, "steam", "m2", m2Match)
		task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m1", m2Tel)
		task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m2", m1Tel)

		var matchCalls, telCalls atomic.Int32
		recs := []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			{Shard: "steam", MatchID: "m2", Source: discovery.SourceIDsFile},
		}
		rep, err := collector.Run(context.Background(), recs, dataDir, "swap-recover", collector.Options{
			Clock:   task003NewFakeClock(t0),
			Workers: 2,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/m1":
					matchCalls.Add(1)
					return task003Resp(req, http.StatusOK, m1Match), nil
				case "https://api.pubg.com/shards/steam/matches/m2":
					matchCalls.Add(1)
					return task003Resp(req, http.StatusOK, m2Match), nil
				case "https://example.invalid/m1":
					telCalls.Add(1)
					return task003Resp(req, http.StatusOK, m1Tel), nil
				case "https://example.invalid/m2":
					telCalls.Add(1)
					return task003Resp(req, http.StatusOK, m2Tel), nil
				default:
					return nil, fmt.Errorf("unexpected GET %s", req.URL.String())
				}
			}),
		})
		if err != nil {
			t.Fatalf("swap recovery Run failed: %v", err)
		}
		if matchCalls.Load() != 0 || telCalls.Load() != 2 {
			t.Errorf("calls = (match %d, tel %d), want (0, 2) to re-verify swapped telemetry", matchCalls.Load(), telCalls.Load())
		}
		if rep.Summary.Complete != 2 || rep.Summary.Skipped != 0 {
			t.Errorf("summary = %+v, want complete=2 skipped=0", rep.Summary)
		}

		store := storage.New(dataDir)
		gotM1Tel, _ := os.ReadFile(store.Path(storage.Telemetry, "steam", "m1"))
		gotM2Tel, _ := os.ReadFile(store.Path(storage.Telemetry, "steam", "m2"))
		if !bytes.Equal(gotM1Tel, m1Tel) {
			t.Errorf("m1 telemetry retained swapped m2 payload instead of authentic m1 telemetry")
		}
		if !bytes.Equal(gotM2Tel, m2Tel) {
			t.Errorf("m2 telemetry retained swapped m1 payload instead of authentic m2 telemetry")
		}
		if m1Man, ok := store.Manifest("steam", "m1"); !ok || m1Man.TelemetrySHA256 != task003SHA256Hex(m1Tel) || m1Man.TelemetryVerification != storage.VerifiedByAssetLink {
			t.Errorf("m1 manifest mismatch: ok=%v m=%+v", ok, m1Man)
		}
		if m2Man, ok := store.Manifest("steam", "m2"); !ok || m2Man.TelemetrySHA256 != task003SHA256Hex(m2Tel) || m2Man.TelemetryVerification != storage.VerifiedByAssetLink {
			t.Errorf("m2 manifest mismatch: ok=%v m=%+v", ok, m2Man)
		}

		// Verified pairs now rerun with 0 GETs.
		var rerunGets atomic.Int32
		rep2, err := collector.Run(context.Background(), recs, dataDir, "swap-rerun", collector.Options{
			Clock:   task003NewFakeClock(t0.Add(time.Minute)),
			Workers: 2,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				rerunGets.Add(1)
				return nil, fmt.Errorf("unexpected rerun GET %s", req.URL.String())
			}),
		})
		if err != nil || rerunGets.Load() != 0 || rep2.Summary.Skipped != 2 {
			t.Errorf("rerun after swap repair: err=%v gets=%d sum=%+v, want skipped=2 gets=0", err, rerunGets.Load(), rep2.Summary)
		}
	})

	t.Run("orphan_telemetry_without_match_refetches_both", func(t *testing.T) {
		dataDir := t.TempDir()
		task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m1", task003MakeTelemetryJSON(99))

		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "orphan-tel", collector.Options{
			Clock: task003NewFakeClock(t0),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls++
					return task003Resp(req, http.StatusOK, matchRaw), nil
				}
				telCalls++
				return task003Resp(req, http.StatusOK, telRaw), nil
			}),
		})
		if err != nil || rep.Summary.Complete != 1 {
			t.Fatalf("Run failed: err=%v sum=%+v", err, rep.Summary)
		}
		if matchCalls != 1 || telCalls != 1 {
			t.Errorf("calls = (match %d, tel %d), want (1, 1)", matchCalls, telCalls)
		}
		gotTel, err := os.ReadFile(storage.New(dataDir).Path(storage.Telemetry, "steam", "m1"))
		if err != nil || !bytes.Equal(gotTel, telRaw) {
			t.Errorf("orphan telemetry was not replaced with verified telemetry")
		}
	})

	t.Run("failed_telemetry_leaves_no_partial_bronze_or_manifest", func(t *testing.T) {
		dataDir := t.TempDir()
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "partial-fail", collector.Options{
			Clock:  task003NewFakeClock(t0),
			Jitter: func() time.Duration { return 0 },
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					return task003Resp(req, http.StatusOK, matchRaw), nil
				}
				resp := task003Resp(req, http.StatusOK, []byte(`[{"_T":"Log`))
				resp.ContentLength = 500
				return resp, nil
			}),
		})
		if err != nil || rep.Summary.Failed != 1 {
			t.Fatalf("err=%v sum=%+v", err, rep.Summary)
		}
		for _, kind := range []string{storage.Matches, storage.Telemetry, storage.Manifests} {
			if _, err := os.Stat(storage.New(dataDir).Path(kind, "steam", "m1")); !os.IsNotExist(err) {
				t.Errorf("unexpected bronze %s file after failed telemetry", kind)
			}
		}
		task003AssertNoBronzeTemps(t, dataDir, "steam")
	})
}

// TestTask003AC2_CorruptChecksumsAndPartialRepair verifies AC2 & Q4 checksum recovery:
// Expected outcomes:
//   - Corrupt telemetry checksum (manifest valid, match good): 0 match GETs, 1 telemetry GET,
//     telemetry repaired atomically, manifest updated, outcome=complete.
//   - Corrupt match checksum (manifest valid, telemetry good, server returns identical match
//     digest): 1 match GET, 0 telemetry GETs, match repaired, outcome=complete.
//   - Corrupt manifest JSON with valid match & telemetry on disk: good match is kept
//     (0 match GETs), telemetry MUST be re-fetched via asset link (1 telemetry GET) because
//     the provenance manifest is broken, manifest rebuilt; subsequent rerun skips with 0 GETs.
//   - Corrupt manifest JSON AND swapped telemetry from another match: 0 match GETs,
//     1 telemetry GET, swapped telemetry replaced with authentic telemetry.
//   - Corrupt manifest JSON AND corrupt telemetry with valid match: 0 match GETs, 1 telemetry GET.
func TestTask003AC2_CorruptChecksumsAndPartialRepair(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 14, 0, 0, 0, time.UTC)
	matchRaw := task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")
	telRaw := task003MakeTelemetryJSON(40)
	recs := []discovery.Record{{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile}}

	seedComplete := func(t *testing.T) string {
		t.Helper()
		dataDir := t.TempDir()
		rep, err := collector.Run(context.Background(), recs, dataDir, "seed", collector.Options{
			Clock: task003NewFakeClock(t0),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					return task003Resp(req, http.StatusOK, matchRaw), nil
				}
				return task003Resp(req, http.StatusOK, telRaw), nil
			}),
		})
		if err != nil || rep.Summary.Complete != 1 {
			t.Fatalf("seed failed: err=%v sum=%+v", err, rep.Summary)
		}
		return dataDir
	}

	t.Run("corrupt_telemetry_checksum_repairs_only_telemetry", func(t *testing.T) {
		dataDir := seedComplete(t)
		corruptTel := task003MakeTelemetryJSON(999) // valid JSON, wrong SHA-256 vs manifest
		task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m1", corruptTel)

		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), recs, dataDir, "repair-tel", collector.Options{
			Clock: task003NewFakeClock(t0.Add(time.Minute)),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls++
					return task003Resp(req, http.StatusOK, matchRaw), nil
				}
				telCalls++
				return task003Resp(req, http.StatusOK, telRaw), nil
			}),
		})
		if err != nil {
			t.Fatalf("repair run failed: %v", err)
		}
		if matchCalls != 0 || telCalls != 1 {
			t.Errorf("calls = (match %d, tel %d), want (0, 1)", matchCalls, telCalls)
		}
		if rep.Summary.Complete != 1 || rep.Summary.Skipped != 0 {
			t.Errorf("summary = %+v, want complete=1 skipped=0", rep.Summary)
		}
		gotTel, _ := os.ReadFile(storage.New(dataDir).Path(storage.Telemetry, "steam", "m1"))
		if !bytes.Equal(gotTel, telRaw) {
			t.Errorf("telemetry was not restored to exact expected bytes")
		}
		task003AssertNoBronzeTemps(t, dataDir, "steam")
	})

	t.Run("corrupt_match_same_digest_preserves_good_telemetry", func(t *testing.T) {
		dataDir := seedComplete(t)
		task003WriteBronzeRaw(t, dataDir, storage.Matches, "steam", "m1", []byte(`{"corrupt":true}`))

		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), recs, dataDir, "repair-match", collector.Options{
			Clock: task003NewFakeClock(t0.Add(time.Minute)),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls++
					return task003Resp(req, http.StatusOK, matchRaw), nil
				}
				telCalls++
				return task003Resp(req, http.StatusOK, telRaw), nil
			}),
		})
		if err != nil {
			t.Fatalf("repair run failed: %v", err)
		}
		if matchCalls != 1 || telCalls != 0 {
			t.Errorf("calls = (match %d, tel %d), want (1, 0)", matchCalls, telCalls)
		}
		if rep.Summary.Complete != 1 || rep.Summary.Skipped != 0 {
			t.Errorf("summary = %+v, want complete=1 skipped=0", rep.Summary)
		}
		gotMatch, _ := os.ReadFile(storage.New(dataDir).Path(storage.Matches, "steam", "m1"))
		if !bytes.Equal(gotMatch, matchRaw) {
			t.Errorf("match was not restored")
		}
	})

	t.Run("corrupt_manifest_json_keeps_match_and_refetches_unverified_telemetry", func(t *testing.T) {
		dataDir := seedComplete(t)
		task003WriteBronzeRaw(t, dataDir, storage.Manifests, "steam", "m1", []byte(`{broken-manifest`))

		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), recs, dataDir, "repair-manifest", collector.Options{
			Clock: task003NewFakeClock(t0.Add(time.Minute)),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls++
					return task003Resp(req, http.StatusOK, matchRaw), nil
				}
				if req.URL.String() == "https://example.invalid/m1" {
					telCalls++
					return task003Resp(req, http.StatusOK, telRaw), nil
				}
				return nil, fmt.Errorf("unexpected GET %s", req.URL.String())
			}),
		})
		if err != nil || matchCalls != 0 || telCalls != 1 || rep.Summary.Complete != 1 {
			t.Errorf("err=%v calls=(match %d, tel %d) sum=%+v, want complete=1 calls=(0, 1)", err, matchCalls, telCalls, rep.Summary)
		}
		if m, ok := storage.New(dataDir).Manifest("steam", "m1"); !ok ||
			m.SchemaVersion != storage.SchemaVersion || m.TelemetryVerification != storage.VerifiedByAssetLink ||
			m.MatchSHA256 != task003SHA256Hex(matchRaw) || m.TelemetrySHA256 != task003SHA256Hex(telRaw) {
			t.Errorf("manifest not rebuilt properly: ok=%v m=%+v", ok, m)
		}

		// Follow-up rerun with rebuilt valid manifest skips with 0 GETs.
		var rerunGets atomic.Int32
		rep2, err := collector.Run(context.Background(), recs, dataDir, "repair-manifest-rerun", collector.Options{
			Clock: task003NewFakeClock(t0.Add(2 * time.Minute)),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				rerunGets.Add(1)
				return nil, fmt.Errorf("unexpected rerun GET %s", req.URL.String())
			}),
		})
		if err != nil || rerunGets.Load() != 0 || rep2.Summary.Skipped != 1 {
			t.Errorf("rerun after manifest rebuild: err=%v gets=%d sum=%+v, want skipped=1 gets=0", err, rerunGets.Load(), rep2.Summary)
		}
	})

	t.Run("corrupt_manifest_with_swapped_telemetry_replaces_telemetry", func(t *testing.T) {
		dataDir := seedComplete(t)
		task003WriteBronzeRaw(t, dataDir, storage.Manifests, "steam", "m1", []byte(`{broken-manifest`))
		task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m1", task003MakeTelemetryJSON(888))

		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), recs, dataDir, "repair-manifest-swap", collector.Options{
			Clock: task003NewFakeClock(t0.Add(time.Minute)),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls++
					return task003Resp(req, http.StatusOK, matchRaw), nil
				}
				telCalls++
				return task003Resp(req, http.StatusOK, telRaw), nil
			}),
		})
		if err != nil || rep.Summary.Complete != 1 {
			t.Fatalf("err=%v sum=%+v", err, rep.Summary)
		}
		if matchCalls != 0 || telCalls != 1 {
			t.Errorf("calls = (match %d, tel %d), want (0, 1)", matchCalls, telCalls)
		}
		gotTel, _ := os.ReadFile(storage.New(dataDir).Path(storage.Telemetry, "steam", "m1"))
		if !bytes.Equal(gotTel, telRaw) {
			t.Errorf("swapped telemetry under corrupt manifest was not replaced with authentic telemetry")
		}
	})

	t.Run("corrupt_manifest_and_corrupt_telemetry_repairs_only_telemetry", func(t *testing.T) {
		dataDir := seedComplete(t)
		task003WriteBronzeRaw(t, dataDir, storage.Manifests, "steam", "m1", []byte(`{broken`))
		task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m1", []byte(`[{"_T":"Log`))

		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), recs, dataDir, "repair-both", collector.Options{
			Clock: task003NewFakeClock(t0.Add(time.Minute)),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls++
					return task003Resp(req, http.StatusOK, matchRaw), nil
				}
				telCalls++
				return task003Resp(req, http.StatusOK, telRaw), nil
			}),
		})
		if err != nil || rep.Summary.Complete != 1 {
			t.Fatalf("err=%v sum=%+v", err, rep.Summary)
		}
		if matchCalls != 0 || telCalls != 1 {
			t.Errorf("calls = (match %d, tel %d), want (0, 1)", matchCalls, telCalls)
		}
	})
}

// TestTask003AC2_IncompleteManifestMetadataValidationAndRecovery verifies AC2, AC3 & Q4-Q5 (C003-06):
// Expected outcomes:
//   - A manifest with matching match/telemetry checksums and status="complete" MUST still be
//     rejected by storage.Store.Manifest and MUST NOT be classified as skipped by collector.Run
//     when fetched_at is missing/empty/zero OR when telemetry_verification is missing, empty,
//     or an unsupported value (e.g. "filename", "unverified").
//   - During recovery of every such incomplete manifest, the valid local match is preserved
//     (0 match GETs), telemetry is re-verified via the match asset link (1 telemetry GET),
//     outcome is complete (attempts=1, skipped=0), and a full manifest with non-zero UTC
//     fetched_at and telemetry_verification="asset_link" is published atomically (0600, no .tmp-*).
//   - After recovery, rerunning with a new run ID issues 0 HTTP GETs and reports skipped=1.
//   - Counterexample: swapped telemetry whose checksum matches an unverified manifest
//     (telemetry_verification="filename_guess") is rejected, replaced with authentic telemetry
//     via 0 match GETs + 1 telemetry GET, and then skips with 0 GETs on rerun.
//   - Negative case: when telemetry re-verification fails (API 404 or CLI broken proxy),
//     incomplete-manifest pairs fail (never silently skipped), leave Manifest() invalid,
//     and cause compiled CLI exit 1 without leaking PUBG_API_KEY.
func TestTask003AC2_IncompleteManifestMetadataValidationAndRecovery(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 14, 30, 0, 0, time.UTC)
	matchRaw := task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")
	telRaw := task003MakeTelemetryJSON(55)
	recs := []discovery.Record{{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile}}

	makeManifestJSON := func(t *testing.T, shard, matchID string, mRaw, tRaw []byte, mutate func(map[string]any)) []byte {
		t.Helper()
		m := map[string]any{
			"schema_version":         storage.SchemaVersion,
			"shard":                  shard,
			"match_id":               matchID,
			"fetched_at":             t0.Format(time.RFC3339),
			"match_bytes":            len(mRaw),
			"telemetry_bytes":        len(tRaw),
			"match_sha256":           task003SHA256Hex(mRaw),
			"telemetry_sha256":       task003SHA256Hex(tRaw),
			"telemetry_verification": storage.VerifiedByAssetLink,
			"status":                 storage.StatusComplete,
		}
		mutate(m)
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatalf("marshal manifest: %v", err)
		}
		return append(raw, '\n')
	}

	invalidCases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{
			name:   "missing_fetched_at",
			mutate: func(m map[string]any) { delete(m, "fetched_at") },
		},
		{
			name:   "empty_fetched_at",
			mutate: func(m map[string]any) { m["fetched_at"] = "" },
		},
		{
			name:   "zero_fetched_at",
			mutate: func(m map[string]any) { m["fetched_at"] = "0001-01-01T00:00:00Z" },
		},
		{
			name:   "missing_telemetry_verification",
			mutate: func(m map[string]any) { delete(m, "telemetry_verification") },
		},
		{
			name:   "empty_telemetry_verification",
			mutate: func(m map[string]any) { m["telemetry_verification"] = "" },
		},
		{
			name:   "unsupported_telemetry_verification_filename",
			mutate: func(m map[string]any) { m["telemetry_verification"] = "filename" },
		},
		{
			name:   "unsupported_telemetry_verification_unverified",
			mutate: func(m map[string]any) { m["telemetry_verification"] = "unverified" },
		},
		{
			name: "missing_both_fetched_at_and_telemetry_verification",
			mutate: func(m map[string]any) {
				delete(m, "fetched_at")
				delete(m, "telemetry_verification")
			},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			task003WriteBronzeRaw(t, dataDir, storage.Matches, "steam", "m1", matchRaw)
			task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m1", telRaw)
			task003WriteBronzeRaw(t, dataDir, storage.Manifests, "steam", "m1", makeManifestJSON(t, "steam", "m1", matchRaw, telRaw, tc.mutate))

			store := storage.New(dataDir)
			if gotM, ok := store.Manifest("steam", "m1"); ok {
				t.Fatalf("Store.Manifest() accepted invalid manifest (%s): %+v", tc.name, gotM)
			}

			tRecover := t0.Add(5 * time.Minute)
			var matchCalls, telCalls atomic.Int32
			rep, err := collector.Run(context.Background(), recs, dataDir, "recover-"+tc.name, collector.Options{
				Clock: task003NewFakeClock(tRecover),
				Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					switch req.URL.String() {
					case "https://api.pubg.com/shards/steam/matches/m1":
						matchCalls.Add(1)
						return task003Resp(req, http.StatusOK, matchRaw), nil
					case "https://example.invalid/m1":
						telCalls.Add(1)
						return task003Resp(req, http.StatusOK, telRaw), nil
					default:
						return nil, fmt.Errorf("unexpected GET %s", req.URL.String())
					}
				}),
			})
			if err != nil {
				t.Fatalf("recovery Run failed: %v", err)
			}
			if matchCalls.Load() != 0 || telCalls.Load() != 1 {
				t.Errorf("calls = (match %d, tel %d), want (0, 1) (keep good match, re-verify telemetry)", matchCalls.Load(), telCalls.Load())
			}
			task003AssertSummaryBalanced(t, rep.Summary)
			if rep.Summary.UniqueIDs != 1 || rep.Summary.Attempted != 1 || rep.Summary.Complete != 1 ||
				rep.Summary.Skipped != 0 || rep.Summary.Failed != 0 || rep.Summary.Pending != 0 {
				t.Errorf("recovery summary = %+v, want unique=1 attempted=1 complete=1 skipped=0", rep.Summary)
			}
			if len(rep.Results) != 1 || rep.Results[0].Outcome != pubg.OutcomeComplete || rep.Results[0].Attempts != 1 {
				t.Errorf("recovery results = %+v, want 1 complete with attempts=1", rep.Results)
			}

			gotM, ok := store.Manifest("steam", "m1")
			if !ok {
				t.Fatalf("Store.Manifest() still false after recovery")
			}
			if gotM.SchemaVersion != storage.SchemaVersion || gotM.Status != storage.StatusComplete ||
				gotM.Shard != "steam" || gotM.MatchID != "m1" ||
				gotM.FetchedAt.IsZero() || !gotM.FetchedAt.Equal(tRecover) ||
				gotM.TelemetryVerification != storage.VerifiedByAssetLink ||
				gotM.MatchBytes != int64(len(matchRaw)) || gotM.TelemetryBytes != int64(len(telRaw)) ||
				gotM.MatchSHA256 != task003SHA256Hex(matchRaw) || gotM.TelemetrySHA256 != task003SHA256Hex(telRaw) {
				t.Errorf("recovered manifest mismatch: %+v", gotM)
			}
			task003AssertFileMode0600(t, store.Path(storage.Manifests, "steam", "m1"))
			task003AssertNoBronzeTemps(t, dataDir, "steam")

			// Follow-up rerun with a new run ID MUST issue 0 GETs and classify as skipped.
			var rerunGets atomic.Int32
			rep2, err := collector.Run(context.Background(), recs, dataDir, "rerun-"+tc.name, collector.Options{
				Clock: task003NewFakeClock(tRecover.Add(time.Minute)),
				Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					rerunGets.Add(1)
					return nil, fmt.Errorf("unexpected rerun GET %s", req.URL.String())
				}),
			})
			if err != nil {
				t.Fatalf("rerun failed: %v", err)
			}
			if rerunGets.Load() != 0 {
				t.Errorf("rerun GETs = %d, want 0", rerunGets.Load())
			}
			task003AssertSummaryBalanced(t, rep2.Summary)
			if rep2.Summary.UniqueIDs != 1 || rep2.Summary.Skipped != 1 || rep2.Summary.Complete != 0 ||
				rep2.Summary.Attempted != 0 || rep2.Summary.Failed != 0 || rep2.Summary.Pending != 0 {
				t.Errorf("rerun summary = %+v, want unique=1 skipped=1 attempted=0", rep2.Summary)
			}
			if len(rep2.Results) != 1 || rep2.Results[0].Outcome != pubg.OutcomeSkipped ||
				rep2.Results[0].Attempts != 0 || rep2.Results[0].DownloadedBytes != 0 {
				t.Errorf("rerun results = %+v, want 1 skipped attempts=0", rep2.Results)
			}
		})
	}

	t.Run("swapped_telemetry_matching_checksum_but_unsupported_verification", func(t *testing.T) {
		dataDir := t.TempDir()
		swappedTel := task003MakeTelemetryJSON(888)
		task003WriteBronzeRaw(t, dataDir, storage.Matches, "steam", "m1", matchRaw)
		task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m1", swappedTel)
		task003WriteBronzeRaw(t, dataDir, storage.Manifests, "steam", "m1", makeManifestJSON(t, "steam", "m1", matchRaw, swappedTel, func(m map[string]any) {
			m["telemetry_verification"] = "filename_guess"
		}))

		store := storage.New(dataDir)
		if _, ok := store.Manifest("steam", "m1"); ok {
			t.Fatalf("Store.Manifest() accepted unsupported telemetry_verification with swapped telemetry")
		}

		var matchCalls, telCalls atomic.Int32
		rep, err := collector.Run(context.Background(), recs, dataDir, "swap-unverified-recover", collector.Options{
			Clock: task003NewFakeClock(t0.Add(time.Minute)),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					matchCalls.Add(1)
					return task003Resp(req, http.StatusOK, matchRaw), nil
				}
				telCalls.Add(1)
				return task003Resp(req, http.StatusOK, telRaw), nil
			}),
		})
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if matchCalls.Load() != 0 || telCalls.Load() != 1 {
			t.Errorf("calls = (match %d, tel %d), want (0, 1)", matchCalls.Load(), telCalls.Load())
		}
		if rep.Summary.Complete != 1 || rep.Summary.Skipped != 0 {
			t.Errorf("summary = %+v, want complete=1 skipped=0", rep.Summary)
		}
		gotTel, err := os.ReadFile(store.Path(storage.Telemetry, "steam", "m1"))
		if err != nil || !bytes.Equal(gotTel, telRaw) {
			t.Errorf("swapped telemetry under unsupported verification was not replaced with authentic telemetry")
		}
		if gotM, ok := store.Manifest("steam", "m1"); !ok ||
			gotM.TelemetryVerification != storage.VerifiedByAssetLink ||
			gotM.TelemetrySHA256 != task003SHA256Hex(telRaw) {
			t.Errorf("manifest after swapped recovery invalid: ok=%v m=%+v", ok, gotM)
		}

		var rerunGets atomic.Int32
		rep2, err := collector.Run(context.Background(), recs, dataDir, "swap-unverified-rerun", collector.Options{
			Clock: task003NewFakeClock(t0.Add(2 * time.Minute)),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				rerunGets.Add(1)
				return nil, fmt.Errorf("unexpected rerun GET %s", req.URL.String())
			}),
		})
		if err != nil || rerunGets.Load() != 0 || rep2.Summary.Skipped != 1 {
			t.Errorf("rerun: err=%v gets=%d sum=%+v, want skipped=1 gets=0", err, rerunGets.Load(), rep2.Summary)
		}
	})

	t.Run("incomplete_manifest_fails_without_skip_when_telemetry_unavailable_api_and_cli", func(t *testing.T) {
		dataDir := t.TempDir()
		mNoTS := task003MakeMatchJSON("steam", "m_no_ts", "https://example.invalid/m_no_ts")
		mBadVer := task003MakeMatchJSON("steam", "m_bad_ver", "https://example.invalid/m_bad_ver")

		task003WriteBronzeRaw(t, dataDir, storage.Matches, "steam", "m_no_ts", mNoTS)
		task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m_no_ts", telRaw)
		task003WriteBronzeRaw(t, dataDir, storage.Manifests, "steam", "m_no_ts", makeManifestJSON(t, "steam", "m_no_ts", mNoTS, telRaw, func(m map[string]any) {
			delete(m, "fetched_at")
		}))

		task003WriteBronzeRaw(t, dataDir, storage.Matches, "steam", "m_bad_ver", mBadVer)
		task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m_bad_ver", telRaw)
		task003WriteBronzeRaw(t, dataDir, storage.Manifests, "steam", "m_bad_ver", makeManifestJSON(t, "steam", "m_bad_ver", mBadVer, telRaw, func(m map[string]any) {
			m["telemetry_verification"] = "unverified"
		}))

		batch := discovery.BuildRecords("steam", discovery.SourceIDsFile, []string{"m_no_ts", "m_bad_ver"}, t0)
		var matchCalls, telCalls atomic.Int32
		rep, err := collector.Run(context.Background(), batch, dataDir, "incomplete-api-fail", collector.Options{
			Clock:   task003NewFakeClock(t0.Add(time.Minute)),
			Workers: 2,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if strings.Contains(req.URL.String(), "/matches/") {
					matchCalls.Add(1)
					return task003Resp(req, http.StatusNotFound, nil), nil
				}
				telCalls.Add(1)
				return task003Resp(req, http.StatusNotFound, nil), nil
			}),
		})
		if err != nil {
			t.Fatalf("API run fatal err: %v", err)
		}
		if matchCalls.Load() != 0 || telCalls.Load() != 2 {
			t.Errorf("calls = (match %d, tel %d), want (0, 2)", matchCalls.Load(), telCalls.Load())
		}
		task003AssertSummaryBalanced(t, rep.Summary)
		if rep.Summary.UniqueIDs != 2 || rep.Summary.Failed != 2 || rep.Summary.Skipped != 0 ||
			rep.Summary.Complete != 0 || rep.Summary.Pending != 0 || rep.Summary.FailedByStage[pubg.StageTelemetry] != 2 {
			t.Errorf("API summary = %+v, want unique=2 failed=2 skipped=0 telemetry=2", rep.Summary)
		}
		store := storage.New(dataDir)
		for _, id := range []string{"m_no_ts", "m_bad_ver"} {
			if _, ok := store.Manifest("steam", id); ok {
				t.Errorf("Manifest(%s) became valid despite failed telemetry re-verification", id)
			}
		}

		// Compiled CLI must also refuse false skipped and exit 1 without leaking PUBG_API_KEY.
		snapPath, err := discovery.WriteSnapshot(dataDir, "incomplete-cli-snap", batch)
		if err != nil {
			t.Fatal(err)
		}
		resCLI := runCollector(t, dataDir, task003BrokenProxyEnv("PUBG_API_KEY="+task003FakeAPIKey),
			"collect", "--snapshot", snapPath, "--data-dir", dataDir, "--run-id", "incomplete-cli-fail", "--workers", "2",
		)
		if resCLI.ExitCode != 1 {
			t.Errorf("CLI exit=%d, want 1; stdout=%q stderr=%q", resCLI.ExitCode, resCLI.Stdout, resCLI.Stderr)
		}
		if strings.Contains(resCLI.Stdout+resCLI.Stderr, task003FakeAPIKey) {
			t.Errorf("PUBG_API_KEY leaked in CLI output")
		}
		sumCLI := task003ReadSummary(t, dataDir, "incomplete-cli-fail")
		task003AssertSummaryBalanced(t, sumCLI)
		if sumCLI.UniqueIDs != 2 || sumCLI.Failed != 2 || sumCLI.Skipped != 0 || sumCLI.Complete != 0 || sumCLI.Pending != 0 {
			t.Errorf("CLI summary = %+v, want unique=2 failed=2 skipped=0", sumCLI)
		}
	})
}

// TestTask003AC2_ConcurrentDuplicatesAndClaimSafety verifies AC2 & Q4 duplicate safety:
// Expected outcomes:
//   - Duplicate (shard, match_id) entries in one run are deduplicated: 1 download pair per
//     unique ID, 1 final line per unique ID in results.jsonl, balanced summary.
//   - Two concurrent runs in the same process targeting the same (shard, match_id) serialize
//     via Claim with zero data race, performing exactly 1 match GET and 1 telemetry GET total
//     (first completes, second skips with 0 GETs).
func TestTask003AC2_ConcurrentDuplicatesAndClaimSafety(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 15, 0, 0, 0, time.UTC)

	t.Run("duplicates_within_one_run_deduped_single_result", func(t *testing.T) {
		var mu sync.Mutex
		gets := map[string]int{}
		dataDir := t.TempDir()
		records := []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			{Shard: "steam", MatchID: "m2", Source: discovery.SourceIDsFile},
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			{Shard: "steam", MatchID: "m2", Source: discovery.SourceIDsFile},
		}
		rep, err := collector.Run(context.Background(), records, dataDir, "dup-single", collector.Options{
			Clock:   task003NewFakeClock(t0),
			Workers: 4,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				url := req.URL.String()
				mu.Lock()
				gets[url]++
				mu.Unlock()
				switch url {
				case "https://api.pubg.com/shards/steam/matches/m1":
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")), nil
				case "https://api.pubg.com/shards/steam/matches/m2":
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m2", "https://example.invalid/m2")), nil
				case "https://example.invalid/m1":
					return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(10)), nil
				case "https://example.invalid/m2":
					return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(20)), nil
				default:
					return nil, fmt.Errorf("unexpected URL %s", url)
				}
			}),
		})
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if rep.Summary.UniqueIDs != 2 || rep.Summary.Complete != 2 {
			t.Errorf("summary = %+v, want unique=2 complete=2", rep.Summary)
		}
		for url, n := range gets {
			if n != 1 {
				t.Errorf("URL %s requested %d times, want 1", url, n)
			}
		}
		lines := task003ReadResults(t, dataDir, "dup-single")
		if len(lines) != 2 {
			t.Errorf("results.jsonl lines = %d, want 2", len(lines))
		}
	})

	t.Run("two_concurrent_runs_same_id_serialize_without_race", func(t *testing.T) {
		dataDir := t.TempDir()
		var matchCalls, telCalls atomic.Int32
		firstInFlight := make(chan struct{})
		releaseFirst := make(chan struct{})
		var firstOnce, releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(releaseFirst) })

		transport := task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
				matchCalls.Add(1)
				firstOnce.Do(func() { close(firstInFlight) })
				<-releaseFirst
				return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")), nil
			}
			telCalls.Add(1)
			return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(33)), nil
		})

		recs := []discovery.Record{{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile}}
		type out struct {
			rep collector.Report
			err error
		}
		ch1 := make(chan out, 1)
		ch2 := make(chan out, 1)

		go func() {
			rep, err := collector.Run(context.Background(), recs, dataDir, "conc-1", collector.Options{
				Transport: transport,
				Clock:     task003NewFakeClock(t0),
			})
			ch1 <- out{rep, err}
		}()

		select {
		case <-firstInFlight:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for first concurrent run to acquire claim")
		}

		// Launch second run while first holds Claim("steam", "m1").
		go func() {
			rep, err := collector.Run(context.Background(), recs, dataDir, "conc-2", collector.Options{
				Transport: transport,
				Clock:     task003NewFakeClock(t0),
			})
			ch2 <- out{rep, err}
		}()

		time.Sleep(25 * time.Millisecond)
		releaseOnce.Do(func() { close(releaseFirst) })

		r1 := <-ch1
		r2 := <-ch2
		if r1.err != nil || r2.err != nil {
			t.Fatalf("concurrent runs failed: err1=%v err2=%v", r1.err, r2.err)
		}
		if matchCalls.Load() != 1 || telCalls.Load() != 1 {
			t.Errorf("total GETs across both runs = (match %d, tel %d), want (1, 1)", matchCalls.Load(), telCalls.Load())
		}
		if r1.rep.Summary.Complete != 1 || r1.rep.Summary.Skipped != 0 {
			t.Errorf("run 1 summary = %+v, want complete=1 skipped=0", r1.rep.Summary)
		}
		if r2.rep.Summary.Complete != 0 || r2.rep.Summary.Skipped != 1 {
			t.Errorf("run 2 summary = %+v, want complete=0 skipped=1", r2.rep.Summary)
		}
		if _, ok := storage.New(dataDir).Manifest("steam", "m1"); !ok {
			t.Errorf("manifest missing/invalid after concurrent runs")
		}
		task003AssertNoBronzeTemps(t, dataDir, "steam")
	})
}

// TestTask003AC3_ZeroGetRerunErrorIsolationSummaryAndExitStatus verifies AC3 & Q5:
// Expected outcomes:
//   - Rerunning a snapshot with a new run ID issues 0 HTTP GETs and marks all good pairs
//     skipped with attempts=0 (verified via API and via compiled CLI binary with exit 0).
//   - Individual match/telemetry failures do not stop independent IDs in the same batch.
//   - summary.json balances (attempted=complete+failed, unique_ids=attempted+skipped+pending)
//     and failed_by_stage matches results.jsonl.
//   - Results Write/Sync/Close I/O errors return non-nil err, never overcount unsaved results
//     in summary.json, roll back partial/unsynced bytes so results.jsonl agrees with summary,
//     and leave Bronze pairs intact for subsequent zero-GET skip.
//   - Storage Publish failure stops the worker pool and records failed + pending accurately.
//   - Compiled CLI exits 0 when all verified pairs skip, exits 1 when unmanifested pairs
//     cannot verify telemetry or when summary.json write fails, and never leaks PUBG_API_KEY.
func TestTask003AC3_ZeroGetRerunErrorIsolationSummaryAndExitStatus(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 16, 0, 0, 0, time.UTC)

	t.Run("zero_get_rerun_api_and_cli_exit_0", func(t *testing.T) {
		dataDir := t.TempDir()
		recs := discovery.BuildRecords("steam", discovery.SourceIDsFile, []string{"m1", "m2", "m3"}, t0)
		snapPath, err := discovery.WriteSnapshot(dataDir, "snap-q5", recs)
		if err != nil {
			t.Fatalf("WriteSnapshot: %v", err)
		}

		var coldGets atomic.Int32
		rep1, err := collector.Run(context.Background(), recs, dataDir, "snap-q5", collector.Options{
			Clock:   task003NewFakeClock(t0),
			Workers: 2,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				coldGets.Add(1)
				for _, id := range []string{"m1", "m2", "m3"} {
					if req.URL.String() == "https://api.pubg.com/shards/steam/matches/"+id {
						return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", id, "https://example.invalid/"+id)), nil
					}
					if req.URL.String() == "https://example.invalid/"+id {
						return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(10)), nil
					}
				}
				return nil, fmt.Errorf("unexpected URL %s", req.URL.String())
			}),
		})
		if err != nil || coldGets.Load() != 6 || rep1.Summary.Complete != 3 {
			t.Fatalf("cold run: err=%v gets=%d sum=%+v", err, coldGets.Load(), rep1.Summary)
		}

		// API rerun with new run ID: 0 GETs, 3 skipped.
		var rerunGets atomic.Int32
		rep2, err := collector.Run(context.Background(), recs, dataDir, "rerun-api", collector.Options{
			Clock: task003NewFakeClock(t0.Add(time.Minute)),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				rerunGets.Add(1)
				return nil, fmt.Errorf("unexpected rerun GET %s", req.URL.String())
			}),
		})
		if err != nil {
			t.Fatalf("API rerun failed: %v", err)
		}
		if rerunGets.Load() != 0 {
			t.Errorf("API rerun GETs = %d, want 0", rerunGets.Load())
		}
		s2 := rep2.Summary
		task003AssertSummaryBalanced(t, s2)
		if s2.UniqueIDs != 3 || s2.Skipped != 3 || s2.Attempted != 0 || s2.Complete != 0 || s2.Failed != 0 || s2.Pending != 0 {
			t.Errorf("API rerun summary = %+v, want unique=3 skipped=3 attempted=0", s2)
		}
		for _, r := range rep2.Results {
			if r.Outcome != pubg.OutcomeSkipped || r.Attempts != 0 || r.DownloadedBytes != 0 {
				t.Errorf("unexpected skipped result: %+v", r)
			}
		}

		// Compiled CLI rerun with new run ID and broken proxy (network impossible): exit 0, 3 skipped.
		res := runCollector(t, dataDir, task003BrokenProxyEnv("PUBG_API_KEY="+task003FakeAPIKey),
			"collect", "--snapshot", snapPath, "--data-dir", dataDir, "--run-id", "rerun-cli",
		)
		if res.ExitCode != 0 {
			t.Fatalf("CLI rerun exit=%d, want 0; stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
		}
		if !strings.Contains(res.Stdout, "0 complete, 0 failed, 3 skipped, 0 pending") {
			t.Errorf("CLI rerun stdout = %q, want '0 complete, 0 failed, 3 skipped, 0 pending'", res.Stdout)
		}
		if strings.Contains(res.Stdout+res.Stderr, task003FakeAPIKey) {
			t.Errorf("PUBG_API_KEY leaked in CLI output")
		}
		sumCLI := task003ReadSummary(t, dataDir, "rerun-cli")
		task003AssertSummaryBalanced(t, sumCLI)
		if sumCLI.RunID != "rerun-cli" || sumCLI.UniqueIDs != 3 || sumCLI.Skipped != 3 || sumCLI.Attempted != 0 {
			t.Errorf("CLI rerun summary.json = %+v", sumCLI)
		}
		sumRaw, _ := os.ReadFile(collector.SummaryPath(dataDir, "rerun-cli"))
		if strings.Contains(string(sumRaw), task003FakeAPIKey) {
			t.Errorf("PUBG_API_KEY leaked in summary.json")
		}
	})

	t.Run("error_isolation_and_balanced_summary", func(t *testing.T) {
		dataDir := t.TempDir()
		// Seed m_skip as already complete before the mixed batch.
		skipRec := []discovery.Record{{Shard: "steam", MatchID: "m_skip", Source: discovery.SourceIDsFile}}
		if _, err := collector.Run(context.Background(), skipRec, dataDir, "seed-skip", collector.Options{
			Clock: task003NewFakeClock(t0),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m_skip" {
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m_skip", "https://example.invalid/m_skip")), nil
				}
				return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(10)), nil
			}),
		}); err != nil {
			t.Fatalf("seed m_skip: %v", err)
		}

		mixed := discovery.BuildRecords("steam", discovery.SourceIDsFile, []string{
			"m_ok1", "m_404", "m_503", "m_bad_tel", "m_skip", "m_ok2",
		}, t0)
		rep, err := collector.Run(context.Background(), mixed, dataDir, "mixed-batch", collector.Options{
			Clock:   task003NewFakeClock(t0.Add(time.Minute)),
			Workers: 3,
			Jitter:  func() time.Duration { return 0 },
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/m_ok1":
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m_ok1", "https://example.invalid/m_ok1")), nil
				case "https://example.invalid/m_ok1":
					return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(11)), nil
				case "https://api.pubg.com/shards/steam/matches/m_ok2":
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m_ok2", "https://example.invalid/m_ok2")), nil
				case "https://example.invalid/m_ok2":
					return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(22)), nil
				case "https://api.pubg.com/shards/steam/matches/m_404":
					return task003Resp(req, http.StatusNotFound, nil), nil
				case "https://api.pubg.com/shards/steam/matches/m_503":
					return task003Resp(req, http.StatusServiceUnavailable, nil), nil
				case "https://api.pubg.com/shards/steam/matches/m_bad_tel":
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m_bad_tel", "https://example.invalid/m_bad_tel")), nil
				case "https://example.invalid/m_bad_tel":
					return task003Resp(req, http.StatusOK, []byte(`[]`)), nil
				default:
					return nil, fmt.Errorf("unexpected URL %s", req.URL.String())
				}
			}),
		})
		if err != nil {
			t.Fatalf("mixed batch returned fatal err: %v", err)
		}
		sum := task003ReadSummary(t, dataDir, "mixed-batch")
		task003AssertSummaryBalanced(t, sum)
		if sum.UniqueIDs != 6 || sum.Complete != 2 || sum.Failed != 3 || sum.Skipped != 1 || sum.Pending != 0 || sum.Attempted != 5 {
			t.Errorf("summary = %+v, want unique=6 complete=2 failed=3 skipped=1 pending=0 attempted=5", sum)
		}
		if sum.FailedByStage[pubg.StageMatch] != 2 || sum.FailedByStage[pubg.StageTelemetry] != 1 {
			t.Errorf("failed_by_stage = %+v, want match=2 telemetry=1", sum.FailedByStage)
		}
		lines := task003ReadResults(t, dataDir, "mixed-batch")
		if len(lines) != 6 || len(rep.Results) != 6 {
			t.Errorf("results count = %d (report %d), want 6", len(lines), len(rep.Results))
		}
	})

	t.Run("results_io_write_sync_close_and_storage_publish_failures", func(t *testing.T) {
		okTransport := task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			for _, id := range []string{"m1", "m2", "m3"} {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/"+id {
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", id, "https://example.invalid/"+id)), nil
				}
				if req.URL.String() == "https://example.invalid/"+id {
					return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(10)), nil
				}
			}
			return nil, fmt.Errorf("unexpected URL %s", req.URL.String())
		})

		// 1) Write error on 2nd result: summary must NOT count unsaved m2, partial line truncated,
		//    Run returns non-nil error, and saved Bronze pairs skip cleanly on next run.
		t.Run("write_error_matches_summary_and_truncates_partial_line", func(t *testing.T) {
			dataDir := t.TempDir()
			recs := discovery.BuildRecords("steam", discovery.SourceIDsFile, []string{"m1", "m2", "m3"}, t0)
			rep, err := collector.Run(context.Background(), recs, dataDir, "io-write-fail", collector.Options{
				Clock:     task003NewFakeClock(t0),
				Workers:   1,
				Transport: okTransport,
				CreateResults: func(path string) (collector.ResultsFile, error) {
					f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
					if err != nil {
						return nil, err
					}
					return &task003FaultResultsFile{file: f, failWriteAt: 2}, nil
				},
			})
			if err == nil {
				t.Fatalf("expected non-nil error on results Write failure")
			}
			sum := task003ReadSummary(t, dataDir, "io-write-fail")
			task003AssertSummaryBalanced(t, sum)
			if sum.UniqueIDs != 3 || sum.Complete != 1 || sum.Attempted != 1 || sum.Failed != 0 || sum.Skipped != 0 || sum.Pending != 2 {
				t.Errorf("summary = %+v, want unique=3 complete=1 attempted=1 pending=2", sum)
			}
			lines := task003ReadResults(t, dataDir, "io-write-fail")
			if len(lines) != 1 || len(rep.Results) != 1 || lines[0].MatchID != "m1" || lines[0].Outcome != pubg.OutcomeComplete {
				t.Errorf("results.jsonl = %+v (report %+v), want exactly 1 saved line for m1", lines, rep.Results)
			}

			// Follow-up run with healthy results file skips m1 & m2 (0 GETs for them) and finishes m3.
			var m1m2Gets atomic.Int32
			rep2, err2 := collector.Run(context.Background(), recs, dataDir, "io-write-recover", collector.Options{
				Clock:   task003NewFakeClock(t0.Add(time.Minute)),
				Workers: 1,
				Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					if strings.HasSuffix(req.URL.String(), "/m1") || strings.HasSuffix(req.URL.String(), "/m2") {
						m1m2Gets.Add(1)
					}
					return okTransport(req)
				}),
			})
			if err2 != nil {
				t.Fatalf("follow-up recovery run failed: %v", err2)
			}
			if m1m2Gets.Load() != 0 {
				t.Errorf("m1/m2 GETs on recovery = %d, want 0 (Bronze pairs already valid)", m1m2Gets.Load())
			}
			task003AssertSummaryBalanced(t, rep2.Summary)
			if rep2.Summary.Complete+rep2.Summary.Skipped != 3 || rep2.Summary.Failed != 0 || rep2.Summary.Pending != 0 {
				t.Errorf("follow-up summary = %+v, want all 3 complete/skipped", rep2.Summary)
			}
		})

		// 2) Sync error on 1st result: file truncated back to 0 bytes, summary reports complete=0 pending=2.
		t.Run("sync_error_rolls_back_results_file_and_marks_pending", func(t *testing.T) {
			dataDir := t.TempDir()
			recs := discovery.BuildRecords("steam", discovery.SourceIDsFile, []string{"m1", "m2"}, t0)
			rep, err := collector.Run(context.Background(), recs, dataDir, "io-sync-fail", collector.Options{
				Clock:     task003NewFakeClock(t0),
				Workers:   1,
				Transport: okTransport,
				CreateResults: func(path string) (collector.ResultsFile, error) {
					f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
					if err != nil {
						return nil, err
					}
					return &task003FaultResultsFile{file: f, failSyncAt: 1}, nil
				},
			})
			if err == nil {
				t.Fatalf("expected non-nil error on results Sync failure")
			}
			sum := task003ReadSummary(t, dataDir, "io-sync-fail")
			task003AssertSummaryBalanced(t, sum)
			if sum.UniqueIDs != 2 || sum.Complete != 0 || sum.Attempted != 0 || sum.Failed != 0 || sum.Skipped != 0 || sum.Pending != 2 {
				t.Errorf("summary = %+v, want unique=2 complete=0 attempted=0 pending=2", sum)
			}
			raw, readErr := os.ReadFile(pubg.ResultsPath(dataDir, "io-sync-fail"))
			if readErr != nil {
				t.Fatalf("read results.jsonl: %v", readErr)
			}
			if len(raw) != 0 || len(rep.Results) != 0 {
				t.Errorf("results.jsonl len=%d (report %d), want 0 bytes after sync rollback", len(raw), len(rep.Results))
			}
		})

		// 3) Close error after synced result still surfaces non-nil error from Run.
		t.Run("close_error_surfaces_run_error", func(t *testing.T) {
			dataDir := t.TempDir()
			recs := discovery.BuildRecords("steam", discovery.SourceIDsFile, []string{"m1"}, t0)
			rep, err := collector.Run(context.Background(), recs, dataDir, "io-close-fail", collector.Options{
				Clock:     task003NewFakeClock(t0),
				Workers:   1,
				Transport: okTransport,
				CreateResults: func(path string) (collector.ResultsFile, error) {
					f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
					if err != nil {
						return nil, err
					}
					return &task003FaultResultsFile{file: f, failClose: true}, nil
				},
			})
			if err == nil {
				t.Fatalf("expected non-nil error on results Close failure")
			}
			if rep.Summary.Complete != 1 || rep.Summary.Pending != 0 {
				t.Errorf("summary = %+v, want synced result still counted complete=1", rep.Summary)
			}
		})

		// 4) Storage Publish failure on m1 stops worker pool before m2, leaving failed=1 pending=1.
		t.Run("storage_publish_failure_stops_pool_leaving_failed_and_pending", func(t *testing.T) {
			dataDir := t.TempDir()
			if err := os.MkdirAll(storage.New(dataDir).Path(storage.Manifests, "steam", "m1"), 0o755); err != nil {
				t.Fatal(err)
			}
			var m2Gets atomic.Int32
			recs := discovery.BuildRecords("steam", discovery.SourceIDsFile, []string{"m1", "m2"}, t0)
			_, err := collector.Run(context.Background(), recs, dataDir, "storage-fail-pool", collector.Options{
				Clock:   task003NewFakeClock(t0),
				Workers: 1,
				Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					if strings.HasSuffix(req.URL.String(), "/m2") {
						m2Gets.Add(1)
					}
					return okTransport(req)
				}),
			})
			if err == nil {
				t.Fatalf("expected fatal storage error from Run")
			}
			if m2Gets.Load() != 0 {
				t.Errorf("m2 GETs = %d, want 0 after storage failure stopped worker pool", m2Gets.Load())
			}
			sum := task003ReadSummary(t, dataDir, "storage-fail-pool")
			task003AssertSummaryBalanced(t, sum)
			if sum.UniqueIDs != 2 || sum.Attempted != 1 || sum.Failed != 1 || sum.Pending != 1 || sum.Complete != 0 ||
				sum.FailedByStage[pubg.StageStorage] != 1 {
				t.Errorf("summary = %+v, want unique=2 attempted=1 failed=1 pending=1 storage=1", sum)
			}
			lines := task003ReadResults(t, dataDir, "storage-fail-pool")
			if len(lines) != 1 || lines[0].MatchID != "m1" || lines[0].Stage != pubg.StageStorage || lines[0].Reason != pubg.ReasonWriteFailed {
				t.Errorf("results.jsonl = %+v, want 1 storage:write_failed line for m1", lines)
			}
		})
	})

	t.Run("cli_exit_nonzero_on_unmanifested_rejection_and_summary_io_error", func(t *testing.T) {
		// Seed m_ok as a verified pair with manifest.
		dataDir := t.TempDir()
		if _, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m_ok", Source: discovery.SourceIDsFile},
		}, dataDir, "seed-cli-ok", collector.Options{
			Clock: task003NewFakeClock(t0),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m_ok" {
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m_ok", "https://example.invalid/m_ok")), nil
				}
				return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(10)), nil
			}),
		}); err != nil {
			t.Fatalf("seed m_ok: %v", err)
		}

		// 1) Unmanifested pair (m_unverified) alongside verified m_ok: CLI skips m_ok (0 GETs),
		//    refuses to trust m_unverified without manifest, fails telemetry fetch on broken proxy,
		//    writes no manifest for m_unverified, redacts API key, and exits 1.
		task003WriteBronzeRaw(t, dataDir, storage.Matches, "steam", "m_unverified", task003MakeMatchJSON("steam", "m_unverified", "https://example.invalid/m_unverified"))
		task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m_unverified", task003MakeTelemetryJSON(15))
		snapMixed, err := discovery.WriteSnapshot(dataDir, "cli-unverified-snap", discovery.BuildRecords("steam", discovery.SourceIDsFile, []string{"m_ok", "m_unverified"}, t0))
		if err != nil {
			t.Fatal(err)
		}
		resFail := runCollector(t, dataDir, task003BrokenProxyEnv("PUBG_API_KEY="+task003FakeAPIKey),
			"collect", "--snapshot", snapMixed, "--data-dir", dataDir, "--run-id", "cli-unverified-run", "--workers", "2",
		)
		if resFail.ExitCode != 1 {
			t.Errorf("CLI unmanifested failure exit=%d, want 1; stdout=%q stderr=%q", resFail.ExitCode, resFail.Stdout, resFail.Stderr)
		}
		if !strings.Contains(resFail.Stderr, "collect: steam/m_unverified: telemetry: network_error") {
			t.Errorf("CLI stderr = %q, want telemetry: network_error for unmanifested pair", resFail.Stderr)
		}
		if strings.Contains(resFail.Stdout+resFail.Stderr, task003FakeAPIKey) {
			t.Errorf("PUBG_API_KEY leaked in CLI failure output")
		}
		if _, ok := storage.New(dataDir).Manifest("steam", "m_unverified"); ok {
			t.Errorf("CLI wrote a manifest for unverified telemetry despite failed telemetry GET")
		}
		sumFail := task003ReadSummary(t, dataDir, "cli-unverified-run")
		task003AssertSummaryBalanced(t, sumFail)
		if sumFail.UniqueIDs != 2 || sumFail.Skipped != 1 || sumFail.Failed != 1 || sumFail.Attempted != 1 || sumFail.Complete != 0 || sumFail.Pending != 0 ||
			sumFail.FailedByStage[pubg.StageTelemetry] != 1 {
			t.Errorf("CLI summary = %+v, want unique=2 skipped=1 failed=1 attempted=1 telemetry=1", sumFail)
		}

		// 2) Summary write I/O failure via compiled CLI (directory at summary.json path) exits 1
		//    even when all Bronze pairs were skipped with 0 GETs.
		snapOK, err := discovery.WriteSnapshot(dataDir, "cli-sum-io-snap", discovery.BuildRecords("steam", discovery.SourceIDsFile, []string{"m_ok"}, t0))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(collector.SummaryPath(dataDir, "cli-sum-io-fail"), 0o755); err != nil {
			t.Fatal(err)
		}
		resIO := runCollector(t, dataDir, task003BrokenProxyEnv("PUBG_API_KEY="+task003FakeAPIKey),
			"collect", "--snapshot", snapOK, "--data-dir", dataDir, "--run-id", "cli-sum-io-fail",
		)
		if resIO.ExitCode != 1 {
			t.Errorf("CLI summary write failure exit=%d, want 1; stdout=%q stderr=%q", resIO.ExitCode, resIO.Stdout, resIO.Stderr)
		}
		if !strings.Contains(resIO.Stderr, "collect: stopped:") {
			t.Errorf("CLI stderr = %q, want 'collect: stopped:' on summary I/O failure", resIO.Stderr)
		}
		if strings.Contains(resIO.Stdout+resIO.Stderr, task003FakeAPIKey) {
			t.Errorf("PUBG_API_KEY leaked in CLI summary I/O failure output")
		}
	})
}

// TestTask003Counterexamples verifies independent counterexamples against subtle contract bugs:
// Expected outcomes:
//   - CE1: When match checksum is corrupt and the re-fetched match has a DIFFERENT digest
//     than the manifest recorded (v2 vs v1), collector MUST also re-fetch telemetry so v2
//     match is never paired with stale v1 telemetry.
//   - CE2: A valid JSON:API match file stored under m1.json whose internal data.id is "m2"
//     (with no manifest) MUST NOT be trusted by filename; collector re-fetches both match
//     and telemetry and overwrites them with true m1 content.
//   - CE3: Same match_id on two different shards (steam/m1 and kakao/m1) MUST NOT collide
//     on Claim, storage paths, manifests, or results; both run concurrently and preserve
//     distinct bytes.
//   - CE4: Signed telemetry URL query secrets never leak in errors, results.jsonl, or summary.
//   - CE5: Reusing a run ID that already has results.jsonl fails with ErrResultsExist before
//     any network GET and leaves prior results.jsonl and summary.json intact.
func TestTask003Counterexamples(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 17, 0, 0, 0, time.UTC)

	t.Run("CE1_changed_match_digest_invalidates_old_telemetry", func(t *testing.T) {
		dataDir := t.TempDir()
		matchV1 := task003MakeMatchJSON("steam", "m1", "https://example.invalid/v1")
		telV1 := task003MakeTelemetryJSON(10)
		matchV2 := task003MakeMatchJSON("steam", "m1", "https://example.invalid/v2")
		telV2 := task003MakeTelemetryJSON(200)
		recs := []discovery.Record{{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile}}

		if _, err := collector.Run(context.Background(), recs, dataDir, "ce1-v1", collector.Options{
			Clock: task003NewFakeClock(t0),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					return task003Resp(req, http.StatusOK, matchV1), nil
				}
				return task003Resp(req, http.StatusOK, telV1), nil
			}),
		}); err != nil {
			t.Fatalf("seed v1: %v", err)
		}

		// Corrupt match file on disk while keeping telV1 and v1 manifest intact.
		task003WriteBronzeRaw(t, dataDir, storage.Matches, "steam", "m1", []byte(`{"damaged":true}`))

		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), recs, dataDir, "ce1-v2", collector.Options{
			Clock: task003NewFakeClock(t0.Add(time.Minute)),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/m1":
					matchCalls++
					return task003Resp(req, http.StatusOK, matchV2), nil
				case "https://example.invalid/v2":
					telCalls++
					return task003Resp(req, http.StatusOK, telV2), nil
				default:
					return nil, fmt.Errorf("unexpected URL %s", req.URL.String())
				}
			}),
		})
		if err != nil || rep.Summary.Complete != 1 {
			t.Fatalf("v2 recovery: err=%v sum=%+v", err, rep.Summary)
		}
		if matchCalls != 1 || telCalls != 1 {
			t.Errorf("calls = (match %d, tel %d), want (1, 1) so v2 match is never paired with v1 telemetry", matchCalls, telCalls)
		}
		store := storage.New(dataDir)
		gotTel, _ := os.ReadFile(store.Path(storage.Telemetry, "steam", "m1"))
		if !bytes.Equal(gotTel, telV2) {
			t.Errorf("telemetry remained stale v1 instead of v2")
		}
		if m, ok := store.Manifest("steam", "m1"); !ok || m.MatchSHA256 != task003SHA256Hex(matchV2) || m.TelemetrySHA256 != task003SHA256Hex(telV2) {
			t.Errorf("manifest does not match v2 pair: ok=%v m=%+v", ok, m)
		}
	})

	t.Run("CE2_tampered_match_wrong_internal_id_not_trusted_by_filename", func(t *testing.T) {
		dataDir := t.TempDir()
		wrongMatch := task003MakeMatchJSON("steam", "m2", "https://example.invalid/m2")
		trueMatch := task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")
		staleTel := task003MakeTelemetryJSON(77)
		trueTel := task003MakeTelemetryJSON(11)

		// No manifest; m1.json holds valid JSON:API for m2!
		task003WriteBronzeRaw(t, dataDir, storage.Matches, "steam", "m1", wrongMatch)
		task003WriteBronzeRaw(t, dataDir, storage.Telemetry, "steam", "m1", staleTel)

		matchCalls, telCalls := 0, 0
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "ce2-id-mismatch", collector.Options{
			Clock: task003NewFakeClock(t0),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/m1":
					matchCalls++
					return task003Resp(req, http.StatusOK, trueMatch), nil
				case "https://example.invalid/m1":
					telCalls++
					return task003Resp(req, http.StatusOK, trueTel), nil
				default:
					return nil, fmt.Errorf("unexpected URL %s", req.URL.String())
				}
			}),
		})
		if err != nil || rep.Summary.Complete != 1 {
			t.Fatalf("CE2 failed: err=%v sum=%+v", err, rep.Summary)
		}
		if matchCalls != 1 || telCalls != 1 {
			t.Errorf("calls = (match %d, tel %d), want (1, 1) to reject tampered filename", matchCalls, telCalls)
		}
		gotMatch, _ := os.ReadFile(storage.New(dataDir).Path(storage.Matches, "steam", "m1"))
		gotTel, _ := os.ReadFile(storage.New(dataDir).Path(storage.Telemetry, "steam", "m1"))
		if !bytes.Equal(gotMatch, trueMatch) || !bytes.Equal(gotTel, trueTel) {
			t.Errorf("tampered match/telemetry files were not replaced with true m1 pair")
		}
	})

	t.Run("CE3_same_match_id_different_shards_isolated_and_concurrent", func(t *testing.T) {
		dataDir := t.TempDir()
		steamMatch := task003MakeMatchJSON("steam", "m1", "https://example.invalid/steam-m1")
		kakaoMatch := task003MakeMatchJSON("kakao", "m1", "https://example.invalid/kakao-m1")
		steamTel := task003MakeTelemetryJSON(101)
		kakaoTel := task003MakeTelemetryJSON(202)

		var inFlightMatches atomic.Int32
		bothEntered := make(chan struct{})
		var once sync.Once

		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			{Shard: "kakao", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "ce3-shards", collector.Options{
			Clock:   task003NewFakeClock(t0),
			Workers: 2,
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/m1":
					if inFlightMatches.Add(1) == 2 {
						once.Do(func() { close(bothEntered) })
					}
					select {
					case <-bothEntered:
					case <-time.After(3 * time.Second):
						return nil, errors.New("shards falsely serialized on Claim")
					}
					return task003Resp(req, http.StatusOK, steamMatch), nil
				case "https://api.pubg.com/shards/kakao/matches/m1":
					if inFlightMatches.Add(1) == 2 {
						once.Do(func() { close(bothEntered) })
					}
					select {
					case <-bothEntered:
					case <-time.After(3 * time.Second):
						return nil, errors.New("shards falsely serialized on Claim")
					}
					return task003Resp(req, http.StatusOK, kakaoMatch), nil
				case "https://example.invalid/steam-m1":
					return task003Resp(req, http.StatusOK, steamTel), nil
				case "https://example.invalid/kakao-m1":
					return task003Resp(req, http.StatusOK, kakaoTel), nil
				default:
					return nil, fmt.Errorf("unexpected URL %s", req.URL.String())
				}
			}),
		})
		if err != nil {
			t.Fatalf("CE3 failed: %v", err)
		}
		if rep.Summary.UniqueIDs != 2 || rep.Summary.Complete != 2 {
			t.Errorf("summary = %+v, want unique=2 complete=2", rep.Summary)
		}
		store := storage.New(dataDir)
		gotSteam, _ := os.ReadFile(store.Path(storage.Telemetry, "steam", "m1"))
		gotKakao, _ := os.ReadFile(store.Path(storage.Telemetry, "kakao", "m1"))
		if !bytes.Equal(gotSteam, steamTel) || !bytes.Equal(gotKakao, kakaoTel) {
			t.Errorf("cross-shard telemetry collision detected")
		}
	})

	t.Run("CE4_signed_telemetry_url_secret_redacted_on_failure", func(t *testing.T) {
		dataDir := t.TempDir()
		signedURL := "https://example.invalid/tel?sig=" + task003SignedSecret
		rep, err := collector.Run(context.Background(), []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "ce4-redact", collector.Options{
			Clock:  task003NewFakeClock(t0),
			Jitter: func() time.Duration { return 0 },
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m1", signedURL)), nil
				}
				return nil, fmt.Errorf("dial failed for %s", signedURL)
			}),
		})
		if err != nil || rep.Summary.Failed != 1 {
			t.Fatalf("err=%v sum=%+v", err, rep.Summary)
		}
		resRaw, _ := os.ReadFile(pubg.ResultsPath(dataDir, "ce4-redact"))
		sumRaw, _ := os.ReadFile(collector.SummaryPath(dataDir, "ce4-redact"))
		if strings.Contains(string(resRaw)+string(sumRaw), task003SignedSecret) {
			t.Errorf("signed telemetry URL secret leaked in results.jsonl or summary.json")
		}
	})

	t.Run("CE5_existing_results_refused_before_network_and_preserved", func(t *testing.T) {
		dataDir := t.TempDir()
		recs := []discovery.Record{{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile}}
		if _, err := collector.Run(context.Background(), recs, dataDir, "dup-run", collector.Options{
			Clock: task003NewFakeClock(t0),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://api.pubg.com/shards/steam/matches/m1" {
					return task003Resp(req, http.StatusOK, task003MakeMatchJSON("steam", "m1", "https://example.invalid/m1")), nil
				}
				return task003Resp(req, http.StatusOK, task003MakeTelemetryJSON(10)), nil
			}),
		}); err != nil {
			t.Fatalf("first run: %v", err)
		}
		origResults, err := os.ReadFile(pubg.ResultsPath(dataDir, "dup-run"))
		if err != nil {
			t.Fatal(err)
		}
		origSummary, err := os.ReadFile(collector.SummaryPath(dataDir, "dup-run"))
		if err != nil {
			t.Fatal(err)
		}

		gets := 0
		rep2, err := collector.Run(context.Background(), recs, dataDir, "dup-run", collector.Options{
			Clock: task003NewFakeClock(t0.Add(time.Minute)),
			Transport: task003RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				gets++
				return nil, errors.New("must not be called")
			}),
		})
		if !errors.Is(err, pubg.ErrResultsExist) {
			t.Errorf("err = %v, want pubg.ErrResultsExist", err)
		}
		if gets != 0 || rep2.Summary.RunID != "" {
			t.Errorf("gets=%d rep2=%+v, want 0 gets and empty report", gets, rep2)
		}
		afterResults, _ := os.ReadFile(pubg.ResultsPath(dataDir, "dup-run"))
		afterSummary, _ := os.ReadFile(collector.SummaryPath(dataDir, "dup-run"))
		if !bytes.Equal(origResults, afterResults) || !bytes.Equal(origSummary, afterSummary) {
			t.Errorf("existing run results/summary modified on refused duplicate run")
		}
	})
}

// TestTask003AC4_DockerAndRunbookContract verifies AC4 packaging and documentation rules:
// Expected outcomes:
//   - Dockerfile builds ./cmd/collector, uses a non-root runtime stage, defines ENTRYPOINT,
//     and never embeds PUBG_API_KEY via ENV or ARG.
//   - .dockerignore defaults to excluding everything (*) and explicitly blocks .env*, *.key,
//     and *.pem so secrets and local data cannot enter the Docker build context.
//   - services/collector.md documents --workers, --timeout, mounting data (-v ...:/data),
//     and passing PUBG_API_KEY at runtime (-e PUBG_API_KEY) without baking keys into image.
func TestTask003AC4_DockerAndRunbookContract(t *testing.T) {
	dockerRaw, err := os.ReadFile(filepath.Join(repoRoot, "Dockerfile"))
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	dockerfile := string(dockerRaw)
	if !strings.Contains(dockerfile, "./cmd/collector") {
		t.Errorf("Dockerfile does not build ./cmd/collector")
	}
	if !strings.Contains(dockerfile, "ENTRYPOINT") {
		t.Errorf("Dockerfile missing ENTRYPOINT")
	}
	if !strings.Contains(strings.ToLower(dockerfile), "nonroot") && !strings.Contains(dockerfile, "USER ") {
		t.Errorf("Dockerfile does not specify non-root runtime user")
	}
	for _, line := range strings.Split(dockerfile, "\n") {
		upper := strings.ToUpper(strings.TrimSpace(line))
		if strings.HasPrefix(upper, "#") {
			continue
		}
		if strings.Contains(upper, "PUBG_API_KEY") {
			t.Errorf("Dockerfile must not embed or declare PUBG_API_KEY: %q", line)
		}
	}

	ignoreRaw, err := os.ReadFile(filepath.Join(repoRoot, ".dockerignore"))
	if err != nil {
		t.Fatalf("read .dockerignore: %v", err)
	}
	ignoreText := string(ignoreRaw)
	for _, want := range []string{"*", ".env", ".key", ".pem"} {
		if !strings.Contains(ignoreText, want) {
			t.Errorf(".dockerignore missing expected protection %q", want)
		}
	}

	runbookRaw, err := os.ReadFile(filepath.Join(repoRoot, "services", "collector.md"))
	if err != nil {
		t.Fatalf("read services/collector.md: %v", err)
	}
	runbook := string(runbookRaw)
	for _, want := range []string{"--workers", "--timeout", ":/data", "-e PUBG_API_KEY"} {
		if !strings.Contains(runbook, want) {
			t.Errorf("services/collector.md missing required guidance %q", want)
		}
	}
}
