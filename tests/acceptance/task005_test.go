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
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/collector"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery/tournament"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

/*
TASK-005 Independent QA Acceptance Suite (CORE01, F005, offline scope)

Expected outcomes derived independently from tasks/TASK-005.md,
docs/research/pubg-api.md, docs/architecture/data-model.md,
docs/testing/fixtures.md (F005), and docs/testing/test-strategy.md:

- Offline scope covers AC1-AC3 and the disabled/unverified behavior of AC4.
- Live AC4 verification is NOT RUN in this offline suite; mock evidence is never
  live evidence and live_verification must remain "NOT_RUN".
- AC1:
  * Duplicate tournament IDs in listing (F005: [t1, t1]) deduplicate before detail
    requests (1 detail GET per distinct tournament).
  * Duplicate match IDs within one tournament (F005: [m1, m1]) or across distinct
    tournaments deduplicate to distinct match records in ids.jsonl (no duplicate
    downloads); cross-tournament claims isolate tournament_id=null in sources.jsonl
    and record a tournament_conflict.
  * Empty listings, empty match relationships, missing relationships, and null
    relationships produce 0 match GETs and 0 synthetic matches; detail sidecars
    always serialize empty match_keys as [] rather than null.
  * Unsafe path-traversal IDs and mismatched detail data.id values are rejected
    without writing files outside data root or echoing raw invalid values.
- AC2:
  * Capability matrix always has all 12 steps (listing, detail, relationships,
    match_ids, match, asset, telemetry, retention, permission, quota, schema,
    metadata), schema_version=1, live_verification="NOT_RUN", UTC timestamps,
    exact request/status counts, missing_fields, reasons, and conclusions.
  * Unsupported is concluded only when route-gone evidence holds (listing 404/410
    or detail 404/410 on >1 tournament); 401, 429, or a single 404 detail stays
    unknown.
  * Retries are bounded to 3 total attempts (429 respects later of Retry-After
    and X-RateLimit-Reset or 60s default, fails fast if wait >1h, stops remaining
    details after rate-limit exhaustion; 5xx backs off 1s then 2s on fake clock).
  * Permanent errors (401/403/404/410/302/invalid_schema) do not retry.
  * Missing/ambiguous/invalid assets issue 0 telemetry GETs; telemetry 404 fails
    without publishing a manifest.
  * Partial recovery tracks reuse per step (match/asset vs telemetry) and matches
    independent HTTP GET counts and schema totals (CR-005-07), including when a
    changed match triggers a fresh telemetry GET whose storage write subsequently
    fails (CR-005-10: telemetry.Reused must remain 0 and report write_failed).
  * Authorization is sent only to verified-host Listing/Detail routes, never to
    match/telemetry/redirect targets; foreign detail hosts are rejected with 0 GETs;
    echoed keys (raw or JSON/Unicode-escaped anywhere in decoded JSON strings,
    including arbitrary extra fields like note and JSON object field names) are
    rejected before writing listing/detail documents or sidecars; synthetic keys
    and signed query secrets never leak into errors, CLI output, matrix, manifests,
    sidecars, results, summaries, or sources.
- AC3:
  * Full mock flow collects through internal/collector (plain and gzip telemetry),
    writes atomic Bronze files (0600 on Unix), valid manifests (schema_version=1,
    complete, asset_link, matching SHA-256/bytes), listing/detail raw + sidecars,
    and verified sources.jsonl with zero leftover .tmp-* entries.
  * Steam fallback matches discovered by multiple methods (samples_api/samples_file
    and ids_file) deduplicate to 1 line per distinct M in runs/{run_id}-steam/ids.jsonl
    and 1 Bronze pair/manifest (CR-005-08), while preserving one provenance line per
    distinct (M, run_id, discovery_method) key in sources.jsonl (CR-005-05).
  * Steam fallback accepts only verified sources (samples_api, samples_file, ids_file)
    with explicit discovery_method mapping and rejects unknown or empty sources
    before sending requests or writing files (CR-005-09).
  * Rerun (tournament.Rerun and CLI collect) issues 0 HTTP GETs for complete pairs,
    marks all pairs skipped with attempts=0, preserves Bronze files byte-for-byte,
    verifies original discovery artifacts (marking listing/detail/relationships
    reused & observed), sets Complete=true for a complete source run, and sets
    Complete=false when original discovery evidence is missing, corrupt, or partial.
  * Duplicate lines in a snapshot ids.jsonl never inflate Reused/M counts, never
    emit duplicate provenance keys, and never issue GETs for complete pairs
    (CR-005-06); conflicting lines for the same match are rejected with 0 GETs.
  * Provenance verification re-parses checksum-verified detail documents, validates
    data.id and exact match_keys parity, and quarantines tampered sidecars, forged
    detail IDs, or missing sidecars so no match is ever misattributed to another
    tournament.
  * Missing/failed tournament branches (F005 detail 401, asset 404) leave Steam
    fallback collection intact, untagged by tournament metadata, and refuse using
    the steam shard for tournament matches.
- AC4 (offline disabled/unverified behavior):
  * Nil or *http.Transport is refused with ErrTournamentLiveDisabled and writes a
    NOT_RUN capability matrix with all 12 steps marked live_disabled/not_run/unknown.
  * Unverified Detail route (nil) issues 0 detail GETs, records route_unverified,
    and keeps Steam fallback working.
  * CLI `collector tournaments` makes 0 network calls, does not leak PUBG_API_KEY,
    writes the NOT_RUN capability matrix, and exits 1 (exit 2 for usage errors).
  * CLI `collector collect --snapshot` refuses any snapshot with a missing or
    corrupt tournament_mock Bronze pair/manifest (including mixed snapshots with
    Steam records) before issuing any outbound network call (exit 1, 0 proxy hits,
    no results/summary written), while preserving valid 0-GET reruns and Steam.
*/

const (
	task005FakeAPIKey    = "SYNTH-T005-KEY-98765"
	task005SignedSecret1 = "SYNTH-T005-SIG-ALPHA-111"
	task005SignedSecret2 = "SYNTH-T005-SIG-BETA-222"
)

type task005RoundTripFunc func(*http.Request) (*http.Response, error)

func (f task005RoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type task005FakeClock struct {
	mu     sync.Mutex
	now    time.Time
	sleeps []time.Duration
}

func task005NewFakeClock(start time.Time) *task005FakeClock {
	return &task005FakeClock{now: start.UTC()}
}

func (c *task005FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *task005FakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	c.sleeps = append(c.sleeps, d)
	if d > 0 {
		c.now = c.now.Add(d)
	}
	c.mu.Unlock()
	return ctx.Err()
}

func (c *task005FakeClock) Sleeps() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]time.Duration, len(c.sleeps))
	copy(out, c.sleeps)
	return out
}

type task005ReqRecord struct {
	URL     string
	Auth    string
	Referer string
	Accept  string
}

type task005ReqCounter struct {
	mu      sync.Mutex
	counts  map[string]int
	records []task005ReqRecord
}

func task005NewReqCounter() *task005ReqCounter {
	return &task005ReqCounter{counts: map[string]int{}}
}

func (c *task005ReqCounter) Record(req *http.Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	u := req.URL.String()
	c.counts[u]++
	c.records = append(c.records, task005ReqRecord{
		URL:     u,
		Auth:    req.Header.Get("Authorization"),
		Referer: req.Header.Get("Referer"),
		Accept:  req.Header.Get("Accept"),
	})
}

func (c *task005ReqCounter) Count(u string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[u]
}

func (c *task005ReqCounter) Total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.records)
}

func (c *task005ReqCounter) Records() []task005ReqRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]task005ReqRecord, len(c.records))
	copy(out, c.records)
	return out
}

func task005Resp(req *http.Request, status int, body []byte, headers ...string) *http.Response {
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

func task005Gzip(t *testing.T, raw []byte) []byte {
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

func task005SHA256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func task005BrokenProxyEnv(extra ...string) []string {
	env := []string{
		"HTTP_PROXY=http://127.0.0.1:1",
		"HTTPS_PROXY=http://127.0.0.1:1",
		"ALL_PROXY=http://127.0.0.1:1",
		"NO_PROXY=",
	}
	return append(env, extra...)
}

// task005StartProxyTrap starts a loopback-only proxy listener to independently
// count whether the CLI binary attempts any outbound HTTP/HTTPS connection.
// If the environment blocks loopback bind, it falls back to task005BrokenProxyEnv.
func task005StartProxyTrap(t *testing.T, extra ...string) (env []string, hits func() int64) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return task005BrokenProxyEnv(extra...), func() int64 { return 0 }
	}
	var count atomic.Int64
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			count.Add(1)
			http.Error(w, "offline proxy trap", http.StatusBadGateway)
		}),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
		<-done
	})
	proxyURL := "http://" + ln.Addr().String()
	base := []string{
		"HTTP_PROXY=" + proxyURL,
		"HTTPS_PROXY=" + proxyURL,
		"ALL_PROXY=" + proxyURL,
		"NO_PROXY=",
	}
	return append(base, extra...), count.Load
}

func task005Routes() pubg.TournamentRoutes {
	return pubg.TournamentRoutes{
		Listing: "https://mock.pubg.invalid/tournaments",
		Detail: func(id string) string {
			return "https://mock.pubg.invalid/tournaments/" + id
		},
	}
}

func task005MakeListingJSON(ids ...string) []byte {
	items := make([]string, 0, len(ids))
	for _, id := range ids {
		items = append(items, fmt.Sprintf(`{"type":"tournament","id":%q}`, id))
	}
	return []byte(fmt.Sprintf(`{"data":[%s]}`, strings.Join(items, ",")))
}

func task005MakeDetailJSON(tournamentID string, matchIDs ...string) []byte {
	items := make([]string, 0, len(matchIDs))
	for _, id := range matchIDs {
		items = append(items, fmt.Sprintf(`{"type":"match","id":%q}`, id))
	}
	return []byte(fmt.Sprintf(
		`{"data":{"type":"tournament","id":%q,"relationships":{"matches":{"data":[%s]}}}}`,
		tournamentID, strings.Join(items, ","),
	))
}

func task005MakeMatchJSON(shard, matchID, telemetryURL string) []byte {
	return []byte(fmt.Sprintf(
		`{"data":{"type":"match","id":%q,"attributes":{"shardId":%q,"createdAt":"2026-12-20T00:00:00Z","duration":1800,"gameMode":"squad-fpp","mapName":"Baltic_Main"},"relationships":{"assets":{"data":[{"type":"asset","id":"asset-%s"}]}}},"included":[{"type":"asset","id":"distractor","attributes":{"URL":"https://example.invalid/distractor"}},{"type":"asset","id":"asset-%s","attributes":{"URL":%q}}]}`,
		matchID, shard, matchID, matchID, telemetryURL,
	))
}

func task005MakeTelemetryJSON(damage int) []byte {
	return []byte(fmt.Sprintf(
		`[{"_T":"LogPlayerTakeDamage","_D":"2026-12-20T00:00:00Z","attacker":{"teamId":1},"victim":{"teamId":2,"location":{"x":3000,"y":0,"z":0}},"damage":%d,"damageTypeCategory":"Damage_Gun"}]`,
		damage,
	))
}

func task005ReadMatrix(t *testing.T, dataDir, runID string) tournament.Matrix {
	t.Helper()
	raw, err := os.ReadFile(tournament.MatrixPath(dataDir, runID))
	if err != nil {
		t.Fatalf("read capability matrix for %s: %v", runID, err)
	}
	var m tournament.Matrix
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal capability matrix for %s: %v", runID, err)
	}
	return m
}

func task005ReadSources(t *testing.T, dataDir, runID string) []tournament.Source {
	t.Helper()
	raw, err := os.ReadFile(storage.SourcesPath(dataDir, runID))
	if err != nil {
		t.Fatalf("read sources.jsonl for %s: %v", runID, err)
	}
	var out []tournament.Source
	dec := json.NewDecoder(bytes.NewReader(raw))
	for dec.More() {
		var s tournament.Source
		if err := dec.Decode(&s); err != nil {
			t.Fatalf("decode sources.jsonl for %s: %v", runID, err)
		}
		out = append(out, s)
	}
	return out
}

func task005AssertAll12Steps(t *testing.T, m tournament.Matrix, wantEvidence string) {
	t.Helper()
	if m.SchemaVersion != 1 {
		t.Errorf("matrix schema_version = %d, want 1", m.SchemaVersion)
	}
	if m.LiveVerification != "NOT_RUN" {
		t.Errorf("matrix live_verification = %q, want NOT_RUN", m.LiveVerification)
	}
	if m.GeneratedAt.IsZero() {
		t.Errorf("matrix generated_at is zero")
	} else if _, offset := m.GeneratedAt.Zone(); offset != 0 {
		t.Errorf("matrix generated_at offset = %d, want UTC (0)", offset)
	}
	wantSteps := []string{
		tournament.StepListing,
		tournament.StepDetail,
		tournament.StepRelationships,
		tournament.StepMatchIDs,
		tournament.StepMatch,
		tournament.StepAsset,
		tournament.StepTelemetry,
		tournament.StepRetention,
		tournament.StepPermission,
		tournament.StepQuota,
		tournament.StepSchema,
		tournament.StepMetadata,
	}
	if len(m.Steps) != len(wantSteps) {
		t.Fatalf("matrix has %d steps, want %d", len(m.Steps), len(wantSteps))
	}
	for i, step := range wantSteps {
		row := m.Steps[i]
		if row.Step != step {
			t.Errorf("step[%d] = %q, want %q", i, row.Step, step)
		}
		if row.Evidence != wantEvidence {
			t.Errorf("step %s evidence = %q, want %q", step, row.Evidence, wantEvidence)
		}
		if row.ObservedAt.IsZero() {
			t.Errorf("step %s observed_at is zero", step)
		}
		switch row.Conclusion {
		case tournament.Observed, tournament.Unsupported, tournament.Unknown:
		default:
			t.Errorf("step %s invalid conclusion %q", step, row.Conclusion)
		}
	}
}

func task005AssertManifestValid(t *testing.T, dataDir, shard, matchID string, wantMatch, wantTel []byte) storage.Manifest {
	t.Helper()
	store := storage.New(dataDir)
	for _, tc := range []struct {
		kind string
		want []byte
	}{
		{storage.Matches, wantMatch},
		{storage.Telemetry, wantTel},
	} {
		p := store.Path(tc.kind, shard, matchID)
		got, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read bronze %s %s/%s: %v", tc.kind, shard, matchID, err)
		}
		if !bytes.Equal(got, tc.want) {
			t.Errorf("bronze %s %s/%s bytes mismatch", tc.kind, shard, matchID)
		}
		if runtime.GOOS != "windows" {
			info, err := os.Stat(p)
			if err != nil {
				t.Fatalf("stat %s: %v", p, err)
			}
			if perm := info.Mode().Perm(); perm != 0o600 {
				t.Errorf("%s mode = %04o, want 0600", p, perm)
			}
		}
	}
	m, ok := store.Manifest(shard, matchID)
	if !ok {
		t.Fatalf("manifest for %s/%s missing or invalid", shard, matchID)
	}
	if m.SchemaVersion != storage.SchemaVersion || m.Status != storage.StatusComplete || m.TelemetryVerification != storage.VerifiedByAssetLink {
		t.Errorf("manifest metadata mismatch: %+v", m)
	}
	if m.MatchBytes != int64(len(wantMatch)) || m.MatchSHA256 != task005SHA256Hex(wantMatch) {
		t.Errorf("manifest match digest mismatch: %+v", m)
	}
	if m.TelemetryBytes != int64(len(wantTel)) || m.TelemetrySHA256 != task005SHA256Hex(wantTel) {
		t.Errorf("manifest telemetry digest mismatch: %+v", m)
	}
	if runtime.GOOS != "windows" {
		mp := store.Path(storage.Manifests, shard, matchID)
		info, err := os.Stat(mp)
		if err != nil {
			t.Fatalf("stat manifest %s: %v", mp, err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Errorf("manifest %s mode = %04o, want 0600", mp, perm)
		}
	}
	return m
}

func task005AssertNoTempEntries(t *testing.T, dataDir, shard string) {
	t.Helper()
	dirs := []string{
		filepath.Join(dataDir, "bronze", storage.Matches, shard),
		filepath.Join(dataDir, "bronze", storage.Telemetry, shard),
		filepath.Join(dataDir, "bronze", storage.Manifests, shard),
		filepath.Join(dataDir, "bronze", "tournaments", "listings"),
		filepath.Join(dataDir, "runs"),
	}
	for _, dir := range dirs {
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
				t.Errorf("leftover temp entry %q in %s", e.Name(), dir)
			}
		}
	}
}

func task005AssertNoSecretsInDir(t *testing.T, dataDir string, alwaysForbidden []string, nonMatchForbidden []string) {
	t.Helper()
	matchesMarker := filepath.Join("bronze", storage.Matches) + string(os.PathSeparator)
	err := filepath.WalkDir(dataDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		content := string(raw)
		for _, s := range alwaysForbidden {
			if s != "" && strings.Contains(content, s) {
				t.Errorf("forbidden secret leaked into %s", p)
			}
		}
		if !strings.Contains(p, matchesMarker) {
			for _, s := range nonMatchForbidden {
				if s != "" && strings.Contains(content, s) {
					t.Errorf("signed URL secret leaked into non-match artifact %s", p)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dataDir, err)
	}
}

func task005SeedTwoTournamentRun(t *testing.T, dataDir, runID string, t0 time.Time) {
	t.Helper()
	routes := task005Routes()
	tel1 := "https://cdn.invalid/t/m1"
	tel2 := "https://cdn.invalid/t/m2"
	rep, err := tournament.Run(context.Background(), tournament.Options{
		DataDir: dataDir,
		RunID:   runID,
		Shard:   "tournament",
		APIKey:  task005FakeAPIKey,
		Routes:  routes,
		Collector: collector.Options{
			Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				switch req.URL.String() {
				case routes.Listing:
					return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1", "t2"), "X-RateLimit-Limit", "10"), nil
				case routes.Detail("t1"):
					return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
				case routes.Detail("t2"):
					return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t2", "m2"), "X-RateLimit-Limit", "10"), nil
				case "https://api.pubg.com/shards/tournament/matches/m1":
					return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m1", tel1)), nil
				case "https://api.pubg.com/shards/tournament/matches/m2":
					return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m2", tel2)), nil
				case tel1:
					return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(10)), nil
				case tel2:
					return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(20)), nil
				default:
					return nil, fmt.Errorf("unexpected URL during seed: %s", req.URL.String())
				}
			}),
			Clock:  task005NewFakeClock(t0),
			Jitter: func() time.Duration { return 0 },
		},
	})
	if err != nil {
		t.Fatalf("seed two-tournament run %s failed: %v", runID, err)
	}
	if !rep.Complete || len(rep.Records) != 2 {
		t.Fatalf("seed two-tournament run %s complete=%v records=%d, want true and 2", runID, rep.Complete, len(rep.Records))
	}
}

// TestTask005AC1_F005DedupEmptyRelationshipsAndConflicts verifies AC1 & F005:
//   - Duplicate tournament IDs and duplicate match references yield distinct
//     lists, exact deduplicated request counts, and single provenance links.
//   - Empty listings, empty match arrays, missing relationships, and null
//     relationships create zero synthetic matches and non-null empty match_keys.
//   - Cross-tournament match claims deduplicate collection while isolating
//     conflicting tournament ownership (tournament_id=null + tournament_conflict).
//   - Unsafe IDs and mismatched detail IDs fail safely without writing outside
//     the data root or quoting invalid values.
func TestTask005AC1_F005DedupEmptyRelationshipsAndConflicts(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 8, 0, 0, 0, time.UTC)

	t.Run("f005_duplicate_tournament_and_match_ids", func(t *testing.T) {
		dataDir := t.TempDir()
		clock := task005NewFakeClock(t0)
		counter := task005NewReqCounter()
		routes := task005Routes()

		listingBody := task005MakeListingJSON("t1", "t1")
		detailBody := task005MakeDetailJSON("t1", "m1", "m1")
		telURL := "https://cdn.invalid/telemetry/m1"
		matchBody := task005MakeMatchJSON("tournament", "m1", telURL)
		telBody := task005MakeTelemetryJSON(25)

		transport := task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			counter.Record(req)
			switch req.URL.String() {
			case routes.Listing:
				return task005Resp(req, http.StatusOK, listingBody, "X-RateLimit-Limit", "10"), nil
			case routes.Detail("t1"):
				return task005Resp(req, http.StatusOK, detailBody, "X-RateLimit-Limit", "10"), nil
			case "https://api.pubg.com/shards/tournament/matches/m1":
				return task005Resp(req, http.StatusOK, matchBody), nil
			case telURL:
				return task005Resp(req, http.StatusOK, telBody), nil
			default:
				return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
			}
		})

		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "f005-dedup",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: transport,
				Clock:     clock,
				Jitter:    func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("tournament.Run failed: %v", err)
		}
		if !rep.Complete {
			t.Errorf("report.Complete = false, want true")
		}
		if len(rep.Conflicts) != 0 {
			t.Errorf("Conflicts = %v, want empty", rep.Conflicts)
		}
		if len(rep.Records) != 1 || rep.Records[0].Shard != "tournament" || rep.Records[0].MatchID != "m1" || rep.Records[0].Source != discovery.SourceTournamentMock {
			t.Fatalf("Records = %+v, want 1 distinct m1 record", rep.Records)
		}

		// Independent request counts: 1 listing, 1 detail (not 2), 1 match, 1 telemetry.
		if counter.Total() != 4 {
			t.Errorf("total HTTP requests = %d, want 4", counter.Total())
		}
		if counter.Count(routes.Listing) != 1 || counter.Count(routes.Detail("t1")) != 1 ||
			counter.Count("https://api.pubg.com/shards/tournament/matches/m1") != 1 || counter.Count(telURL) != 1 {
			t.Errorf("unexpected per-URL request counts: listing=%d detail=%d match=%d tel=%d",
				counter.Count(routes.Listing), counter.Count(routes.Detail("t1")),
				counter.Count("https://api.pubg.com/shards/tournament/matches/m1"), counter.Count(telURL))
		}

		// Snapshot ids.jsonl must hold exactly 1 distinct match.
		snapRaw, err := os.ReadFile(filepath.Join(dataDir, "runs", "f005-dedup", "ids.jsonl"))
		if err != nil {
			t.Fatalf("read ids.jsonl: %v", err)
		}
		snapRecs, err := discovery.ParseSnapshot(snapRaw)
		if err != nil || len(snapRecs) != 1 || snapRecs[0].MatchID != "m1" {
			t.Fatalf("snapshot records = %+v (err=%v), want 1 record for m1", snapRecs, err)
		}

		// Detail sidecar match_keys must be deduplicated to 1 key.
		details, err := storage.New(dataDir).Details("f005-dedup")
		if err != nil || len(details) != 1 {
			t.Fatalf("Details = %+v (err=%v), want 1", details, err)
		}
		wantKeys := []storage.MatchKey{{Shard: "tournament", MatchID: "m1"}}
		if !reflect.DeepEqual(details[0].MatchKeys, wantKeys) {
			t.Errorf("detail match_keys = %+v, want %+v", details[0].MatchKeys, wantKeys)
		}

		// Sources provenance must have 1 line tied to t1.
		sources := task005ReadSources(t, dataDir, "f005-dedup")
		if len(sources) != 1 {
			t.Fatalf("sources count = %d, want 1", len(sources))
		}
		if sources[0].SourceType != "tournament" || sources[0].DiscoveryMethod != "tournament" ||
			sources[0].TournamentID == nil || *sources[0].TournamentID != "t1" ||
			sources[0].TournamentPath == nil || *sources[0].TournamentPath != storage.DetailPath("t1", "f005-dedup") {
			t.Errorf("unexpected source record: %+v", sources[0])
		}

		// Matrix assertions.
		m := task005ReadMatrix(t, dataDir, "f005-dedup")
		task005AssertAll12Steps(t, m, tournament.EvidenceMock)
		if r := m.Row(tournament.StepListing); r.Requests != 1 || r.Succeeded != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("listing row = %+v", r)
		}
		if r := m.Row(tournament.StepDetail); r.Requests != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("detail row = %+v", r)
		}
		if r := m.Row(tournament.StepMatchIDs); r.Attempted != 2 || r.Succeeded != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("match_ids row = %+v, want attempted=2 succeeded=1", r)
		}
	})

	t.Run("empty_listing_and_empty_or_missing_relationships_no_fake_matches", func(t *testing.T) {
		// 1) Empty listing [].
		dataDirEmpty := t.TempDir()
		counterEmpty := task005NewReqCounter()
		routes := task005Routes()
		repEmpty, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDirEmpty,
			RunID:   "empty-listing",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counterEmpty.Record(req)
					if req.URL.String() == routes.Listing {
						return task005Resp(req, http.StatusOK, task005MakeListingJSON()), nil
					}
					return nil, fmt.Errorf("unexpected request on empty listing: %s", req.URL.String())
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("empty listing Run failed: %v", err)
		}
		if counterEmpty.Total() != 1 {
			t.Errorf("empty listing requests = %d, want 1", counterEmpty.Total())
		}
		if len(repEmpty.Records) != 0 || repEmpty.Complete {
			t.Errorf("empty listing records=%d complete=%v, want 0 and false", len(repEmpty.Records), repEmpty.Complete)
		}
		if r := repEmpty.Matrix.Row(tournament.StepListing); r.Reasons[tournament.ReasonEmpty] != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("empty listing row = %+v", r)
		}
		if r := repEmpty.Matrix.Row(tournament.StepDetail); r.Requests != 0 || r.Reasons[tournament.ReasonNotReached] != 1 {
			t.Errorf("empty listing detail row = %+v", r)
		}
		idsRaw, err := os.ReadFile(filepath.Join(dataDirEmpty, "runs", "empty-listing", "ids.jsonl"))
		if err != nil || len(idsRaw) != 0 {
			t.Errorf("empty listing ids.jsonl len=%d err=%v, want empty file", len(idsRaw), err)
		}

		// 2) Detail with empty array, missing relationships, and null matches.data.
		dataDirRel := t.TempDir()
		counterRel := task005NewReqCounter()
		repRel, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDirRel,
			RunID:   "empty-rels",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counterRel.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t-empty", "t-missing", "t-null")), nil
					case routes.Detail("t-empty"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t-empty")), nil
					case routes.Detail("t-missing"):
						return task005Resp(req, http.StatusOK, []byte(`{"data":{"type":"tournament","id":"t-missing"}}`)), nil
					case routes.Detail("t-null"):
						return task005Resp(req, http.StatusOK, []byte(`{"data":{"type":"tournament","id":"t-null","relationships":{"matches":{"data":null}}}}`)), nil
					default:
						return nil, fmt.Errorf("unexpected request on empty relationships: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("empty relationships Run failed: %v", err)
		}
		if counterRel.Total() != 4 {
			t.Errorf("empty relationships total requests = %d, want 4 (1 listing + 3 detail, 0 matches)", counterRel.Total())
		}
		if len(repRel.Records) != 0 || repRel.Complete {
			t.Errorf("empty relationships records=%d complete=%v, want 0 and false", len(repRel.Records), repRel.Complete)
		}
		relRow := repRel.Matrix.Row(tournament.StepRelationships)
		if relRow.Attempted != 3 || relRow.Succeeded != 1 || relRow.Reasons[tournament.ReasonEmpty] != 1 || relRow.Reasons[tournament.ReasonFieldMissing] != 2 {
			t.Errorf("relationships row = %+v", relRow)
		}
		if !slices.Contains(relRow.MissingFields, "data.relationships.matches.data") {
			t.Errorf("relationships missing_fields = %v, want data.relationships.matches.data", relRow.MissingFields)
		}
		// Sidecar for t-empty must encode match_keys as [] rather than null.
		sidecarRaw, err := os.ReadFile(filepath.Join(dataDirRel, "bronze", "tournaments", "details", "t-empty", "empty-rels.manifest.json"))
		if err != nil {
			t.Fatalf("read t-empty sidecar: %v", err)
		}
		if !strings.Contains(string(sidecarRaw), `"match_keys":[]`) {
			t.Errorf("t-empty sidecar should encode empty array match_keys:[], got %s", string(sidecarRaw))
		}
		if sources := task005ReadSources(t, dataDirRel, "empty-rels"); len(sources) != 0 {
			t.Errorf("sources for empty relationships = %+v, want empty", sources)
		}
	})

	t.Run("cross_tournament_match_conflict_isolated", func(t *testing.T) {
		dataDir := t.TempDir()
		counter := task005NewReqCounter()
		routes := task005Routes()

		telShared := "https://cdn.invalid/telemetry/m-shared"
		telOnly2 := "https://cdn.invalid/telemetry/m-only2"

		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "conflict-run",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1", "t2")), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m-shared")), nil
					case routes.Detail("t2"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t2", "m-shared", "m-only2")), nil
					case "https://api.pubg.com/shards/tournament/matches/m-shared":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m-shared", telShared)), nil
					case "https://api.pubg.com/shards/tournament/matches/m-only2":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m-only2", telOnly2)), nil
					case telShared:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(10)), nil
					case telOnly2:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(20)), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("conflict Run failed: %v", err)
		}
		// 1 listing + 2 details + 2 matches + 2 telemetries = 7 GETs (m-shared fetched once).
		if counter.Total() != 7 {
			t.Errorf("total requests = %d, want 7", counter.Total())
		}
		if !reflect.DeepEqual(rep.Conflicts, []string{"m-shared"}) {
			t.Errorf("Conflicts = %v, want [m-shared]", rep.Conflicts)
		}
		if rep.Matrix.Row(tournament.StepRelationships).Reasons[tournament.ReasonConflict] != 1 {
			t.Errorf("relationships conflict reason = %+v, want 1", rep.Matrix.Row(tournament.StepRelationships).Reasons)
		}
		sources := task005ReadSources(t, dataDir, "conflict-run")
		if len(sources) != 2 {
			t.Fatalf("sources len = %d, want 2", len(sources))
		}
		byMatch := map[string]tournament.Source{}
		for _, s := range sources {
			byMatch[s.MatchID] = s
		}
		if s := byMatch["m-shared"]; s.SourceType != "tournament" || s.TournamentID != nil || s.TournamentPath != nil {
			t.Errorf("conflicting match should isolate tournament_id/path to nil, got %+v", s)
		}
		if s := byMatch["m-only2"]; s.SourceType != "tournament" || s.TournamentID == nil || *s.TournamentID != "t2" {
			t.Errorf("unique match should keep tournament_id=t2, got %+v", s)
		}
	})

	t.Run("counterexample_unsafe_id_and_detail_id_mismatch", func(t *testing.T) {
		routes := task005Routes()

		// 1) Unsafe path-traversal tournament ID in listing.
		outerDir := t.TempDir()
		dataDir1 := filepath.Join(outerDir, "data")
		counter1 := task005NewReqCounter()
		rep1, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir1,
			RunID:   "unsafe-id",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter1.Record(req)
					return task005Resp(req, http.StatusOK, []byte(`{"data":[{"type":"tournament","id":"../escape"}]}`)), nil
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("unsafe listing Run returned unexpected local error: %v", err)
		}
		if counter1.Total() != 1 {
			t.Errorf("unsafe listing requests = %d, want 1", counter1.Total())
		}
		if rep1.Matrix.Row(tournament.StepListing).Reasons[pubg.ReasonInvalidSchema] != 1 {
			t.Errorf("listing reasons = %+v, want invalid_schema", rep1.Matrix.Row(tournament.StepListing).Reasons)
		}
		if _, err := os.Stat(filepath.Join(outerDir, "escape.json")); !os.IsNotExist(err) {
			t.Errorf("file escaped data root")
		}
		matrixRaw, _ := os.ReadFile(tournament.MatrixPath(dataDir1, "unsafe-id"))
		if strings.Contains(string(matrixRaw), "escape") {
			t.Errorf("matrix leaked unsafe ID value")
		}

		// 2) Detail document with mismatched data.id.
		dataDir2 := t.TempDir()
		counter2 := task005NewReqCounter()
		rep2, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir2,
			RunID:   "mismatch-detail",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter2.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1")), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t-other", "m1")), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("mismatch detail Run returned unexpected local error: %v", err)
		}
		if counter2.Total() != 2 {
			t.Errorf("mismatch detail requests = %d, want 2 (no match fetch)", counter2.Total())
		}
		if rep2.Matrix.Row(tournament.StepDetail).Reasons[pubg.ReasonTournamentMismatch] != 1 {
			t.Errorf("detail reasons = %+v, want tournament_id_mismatch", rep2.Matrix.Row(tournament.StepDetail).Reasons)
		}
		if rep2.Matrix.Row(tournament.StepSchema).Reasons["detail_"+pubg.ReasonTournamentMismatch] != 1 {
			t.Errorf("schema reasons = %+v, want detail_tournament_id_mismatch", rep2.Matrix.Row(tournament.StepSchema).Reasons)
		}
		if _, err := os.Stat(filepath.Join(dataDir2, "bronze", "tournaments", "details", "t1", "mismatch-detail.json")); !os.IsNotExist(err) {
			t.Errorf("mismatched detail should not be stored")
		}
	})
}

// TestTask005AC2_MatrixPerStepErrorsRetriesAndRedaction verifies AC2:
//   - All 12 matrix steps populated with expected conclusions (observed/unsupported/unknown).
//   - 401/404/410/429/503 status handling, bounded retries (max 3), fake-clock backoff,
//     and stopping remaining details after rate-limit exhaustion.
//   - Missing/ambiguous/invalid assets (0 telemetry GETs) and missing metadata/quota headers.
//   - Strict no-credential-forwarding, redirect refusal, foreign-host rejection,
//     echoed-key rejection (including Unicode-escaped keys in extra fields and field names),
//     and complete secret redaction across all outputs.
func TestTask005AC2_MatrixPerStepErrorsRetriesAndRedaction(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	routes := task005Routes()

	t.Run("unsupported_conclusions_and_single_detail_404_counterexample", func(t *testing.T) {
		// 1) Listing 410 -> StepListing unsupported, 1 request (no retry).
		dataDir1 := t.TempDir()
		c1 := task005NewReqCounter()
		rep1, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir1,
			RunID:   "listing-410",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					c1.Record(req)
					return task005Resp(req, http.StatusGone, []byte(`{"errors":[{"title":"Gone"}]}`)), nil
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("listing 410 Run failed: %v", err)
		}
		if c1.Total() != 1 || rep1.Complete {
			t.Errorf("listing 410 requests=%d complete=%v, want 1 and false", c1.Total(), rep1.Complete)
		}
		m1 := task005ReadMatrix(t, dataDir1, "listing-410")
		task005AssertAll12Steps(t, m1, tournament.EvidenceMock)
		if r := m1.Row(tournament.StepListing); r.Conclusion != tournament.Unsupported || r.HTTPStatus["410"] != 1 || r.Reasons["http_410"] != 1 {
			t.Errorf("listing 410 row = %+v, want unsupported", r)
		}
		if r := m1.Row(tournament.StepRetention); r.Conclusion != tournament.Unknown || r.Reasons[tournament.ReasonNeedsLive] != 1 {
			t.Errorf("retention row = %+v, want unknown/needs_live_samples", r)
		}

		// 2) Detail 404 on >=2 tournaments -> StepDetail unsupported.
		dataDir2 := t.TempDir()
		c2 := task005NewReqCounter()
		rep2, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir2,
			RunID:   "detail-404-two",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					c2.Record(req)
					if req.URL.String() == routes.Listing {
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1", "t2")), nil
					}
					return task005Resp(req, http.StatusNotFound, []byte(`{}`)), nil
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("detail 404 two Run failed: %v", err)
		}
		if c2.Total() != 3 {
			t.Errorf("detail 404 two requests = %d, want 3", c2.Total())
		}
		if r := rep2.Matrix.Row(tournament.StepDetail); r.Conclusion != tournament.Unsupported || r.HTTPStatus["404"] != 2 {
			t.Errorf("detail 404 two row = %+v, want unsupported", r)
		}

		// 3) Counterexample: single detail 404 must stay unknown (one missing sample is not proof).
		dataDir3 := t.TempDir()
		c3 := task005NewReqCounter()
		rep3, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir3,
			RunID:   "detail-404-one",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					c3.Record(req)
					if req.URL.String() == routes.Listing {
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t-old")), nil
					}
					return task005Resp(req, http.StatusNotFound, []byte(`{}`)), nil
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("detail 404 one Run failed: %v", err)
		}
		if c3.Total() != 2 {
			t.Errorf("detail 404 one requests = %d, want 2", c3.Total())
		}
		if r := rep3.Matrix.Row(tournament.StepDetail); r.Conclusion != tournament.Unknown || r.HTTPStatus["404"] != 1 {
			t.Errorf("single detail 404 row = %+v, want unknown (not unsupported)", r)
		}
	})

	t.Run("http_401_unauthorized_no_retry_unknown_conclusion", func(t *testing.T) {
		// Listing 401.
		dataDir := t.TempDir()
		clock := task005NewFakeClock(t0)
		counter := task005NewReqCounter()
		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "listing-401",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					return task005Resp(req, http.StatusUnauthorized, []byte(`{"errors":[{"title":"Unauthorized"}]}`)), nil
				}),
				Clock: clock,
			},
		})
		if err != nil {
			t.Fatalf("listing 401 Run failed: %v", err)
		}
		if counter.Total() != 1 || len(clock.Sleeps()) != 0 {
			t.Errorf("401 requests=%d sleeps=%v, want 1 request and 0 sleeps", counter.Total(), clock.Sleeps())
		}
		if r := rep.Matrix.Row(tournament.StepListing); r.HTTPStatus["401"] != 1 || r.Reasons[pubg.ReasonUnauthorized] != 1 || r.Conclusion != tournament.Unknown {
			t.Errorf("listing 401 row = %+v", r)
		}
		if r := rep.Matrix.Row(tournament.StepPermission); r.Reasons["listing_denied"] != 1 {
			t.Errorf("permission row = %+v, want listing_denied=1", r)
		}
		task005AssertNoSecretsInDir(t, dataDir, []string{task005FakeAPIKey}, nil)
	})

	t.Run("http_429_recovery_bounded_retries_and_503_backoff", func(t *testing.T) {
		// 1) 429 -> 200 recovery choosing later of Retry-After (5s) and X-RateLimit-Reset (+12s).
		dataDir1 := t.TempDir()
		clock1 := task005NewFakeClock(t0)
		c1 := task005NewReqCounter()
		var detailAttempt int
		var mu1 sync.Mutex
		telURL := "https://cdn.invalid/telemetry/m429"
		rep1, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir1,
			RunID:   "rl-recover",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					c1.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"),
							"X-RateLimit-Limit", "10",
							"X-RateLimit-Remaining", "9",
							"X-RateLimit-Reset", strconv.FormatInt(t0.Add(60*time.Second).Unix(), 10),
						), nil
					case routes.Detail("t1"):
						mu1.Lock()
						detailAttempt++
						n := detailAttempt
						mu1.Unlock()
						if n == 1 {
							return task005Resp(req, http.StatusTooManyRequests, []byte(`{}`),
								"Retry-After", "5",
								"X-RateLimit-Reset", strconv.FormatInt(t0.Add(12*time.Second).Unix(), 10),
								"X-RateLimit-Limit", "10",
							), nil
						}
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m429"),
							"X-RateLimit-Limit", "10",
						), nil
					case "https://api.pubg.com/shards/tournament/matches/m429":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m429", telURL)), nil
					case telURL:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(15)), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock:  clock1,
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("429 recovery Run failed: %v", err)
		}
		if !rep1.Complete {
			t.Errorf("429 recovery Complete = false, want true")
		}
		if !reflect.DeepEqual(clock1.Sleeps(), []time.Duration{12 * time.Second}) {
			t.Errorf("429 recovery sleeps = %v, want [12s]", clock1.Sleeps())
		}
		if r := rep1.Matrix.Row(tournament.StepDetail); r.Requests != 2 || r.HTTPStatus["429"] != 1 || r.HTTPStatus["200"] != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("429 recovery detail row = %+v", r)
		}
		if r := rep1.Matrix.Row(tournament.StepQuota); r.HTTPStatus["429"] != 1 || r.Reasons[pubg.ReasonRateLimited] != 1 {
			t.Errorf("429 recovery quota row = %+v", r)
		}

		// 2) Persistent 429 without headers: bounded at 3 attempts (2 sleeps of 60s), stops remaining t2.
		dataDir2 := t.TempDir()
		clock2 := task005NewFakeClock(t0)
		c2 := task005NewReqCounter()
		rep2, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir2,
			RunID:   "rl-exhaust",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					c2.Record(req)
					if req.URL.String() == routes.Listing {
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1", "t2")), nil
					}
					return task005Resp(req, http.StatusTooManyRequests, []byte(`{}`)), nil
				}),
				Clock:  clock2,
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("persistent 429 Run failed: %v", err)
		}
		if c2.Count(routes.Detail("t1")) != 3 || c2.Count(routes.Detail("t2")) != 0 {
			t.Errorf("detail counts t1=%d t2=%d, want 3 and 0", c2.Count(routes.Detail("t1")), c2.Count(routes.Detail("t2")))
		}
		if !reflect.DeepEqual(clock2.Sleeps(), []time.Duration{time.Minute, time.Minute}) {
			t.Errorf("persistent 429 sleeps = %v, want [1m0s 1m0s]", clock2.Sleeps())
		}
		if r := rep2.Matrix.Row(tournament.StepDetail); r.Conclusion != tournament.Unknown ||
			r.Reasons[pubg.ReasonRateLimited] != 1 || r.Reasons[tournament.ReasonNotTried] != 1 {
			t.Errorf("persistent 429 detail row = %+v", r)
		}

		// 3) 429 wait > 1h fails fast with 1 attempt and 0 sleeps.
		dataDir3 := t.TempDir()
		clock3 := task005NewFakeClock(t0)
		c3 := task005NewReqCounter()
		rep3, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir3,
			RunID:   "rl-over-1h",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					c3.Record(req)
					return task005Resp(req, http.StatusTooManyRequests, []byte(`{}`), "Retry-After", "4000"), nil
				}),
				Clock: clock3,
			},
		})
		if err != nil {
			t.Fatalf("429 >1h Run failed: %v", err)
		}
		if c3.Total() != 1 || len(clock3.Sleeps()) != 0 {
			t.Errorf("429 >1h requests=%d sleeps=%v, want 1 and []", c3.Total(), clock3.Sleeps())
		}
		if rep3.Matrix.Row(tournament.StepListing).Reasons[pubg.ReasonRateLimited] != 1 {
			t.Errorf("429 >1h listing row = %+v", rep3.Matrix.Row(tournament.StepListing))
		}

		// 4) Persistent 503 on listing: bounded at 3 attempts, backoff 1s then 2s.
		dataDir4 := t.TempDir()
		clock4 := task005NewFakeClock(t0)
		c4 := task005NewReqCounter()
		rep4, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir4,
			RunID:   "listing-503",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					c4.Record(req)
					return task005Resp(req, http.StatusServiceUnavailable, []byte("unavailable")), nil
				}),
				Clock:  clock4,
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("503 Run failed: %v", err)
		}
		if c4.Total() != 3 {
			t.Errorf("503 requests = %d, want 3", c4.Total())
		}
		if !reflect.DeepEqual(clock4.Sleeps(), []time.Duration{time.Second, 2 * time.Second}) {
			t.Errorf("503 sleeps = %v, want [1s 2s]", clock4.Sleeps())
		}
		if r := rep4.Matrix.Row(tournament.StepListing); r.HTTPStatus["503"] != 3 || r.Reasons["http_503"] != 1 || r.Conclusion != tournament.Unknown {
			t.Errorf("503 listing row = %+v", r)
		}
	})

	t.Run("missing_ambiguous_invalid_assets_and_missing_metadata_fields", func(t *testing.T) {
		// 1) Missing, ambiguous, and non-HTTPS asset references -> 0 telemetry GETs, 0 Bronze files.
		dataDir := t.TempDir()
		counter := task005NewReqCounter()
		matchMissing := []byte(`{"data":{"type":"match","id":"m-miss","attributes":{"shardId":"tournament"},"relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[]}`)
		matchAmbig := []byte(`{"data":{"type":"match","id":"m-amb","attributes":{"shardId":"tournament"},"relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"a1","attributes":{"URL":"https://cdn.invalid/1"}},{"type":"asset","id":"a1","attributes":{"URL":"https://cdn.invalid/2"}}]}`)
		matchBadURL := []byte(`{"data":{"type":"match","id":"m-http","attributes":{"shardId":"tournament"},"relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"a1","attributes":{"URL":"http://cdn.invalid/insecure"}}]}`)

		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "asset-errors",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1")), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m-miss", "m-amb", "m-http")), nil
					case "https://api.pubg.com/shards/tournament/matches/m-miss":
						return task005Resp(req, http.StatusOK, matchMissing), nil
					case "https://api.pubg.com/shards/tournament/matches/m-amb":
						return task005Resp(req, http.StatusOK, matchAmbig), nil
					case "https://api.pubg.com/shards/tournament/matches/m-http":
						return task005Resp(req, http.StatusOK, matchBadURL), nil
					default:
						return nil, fmt.Errorf("telemetry should not be fetched: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("asset errors Run failed: %v", err)
		}
		if counter.Total() != 5 {
			t.Errorf("asset errors requests = %d, want 5 (1 listing + 1 detail + 3 matches, 0 telemetry)", counter.Total())
		}
		if rep.Complete {
			t.Errorf("asset errors Complete = true, want false")
		}
		if r := rep.Matrix.Row(tournament.StepMatch); r.Attempted != 3 || r.Succeeded != 3 || r.Conclusion != tournament.Observed {
			t.Errorf("match row = %+v", r)
		}
		assetRow := rep.Matrix.Row(tournament.StepAsset)
		if assetRow.Attempted != 3 || assetRow.Succeeded != 0 || assetRow.Conclusion != tournament.Unknown ||
			assetRow.Reasons[pubg.ReasonAssetMissing] != 1 ||
			assetRow.Reasons[pubg.ReasonAssetAmbiguous] != 1 ||
			assetRow.Reasons[pubg.ReasonAssetURLInvalid] != 1 {
			t.Errorf("asset row = %+v", assetRow)
		}
		if r := rep.Matrix.Row(tournament.StepTelemetry); r.Requests != 0 || r.Conclusion != tournament.Unknown {
			t.Errorf("telemetry row = %+v, want 0 requests", r)
		}
		store := storage.New(dataDir)
		for _, id := range []string{"m-miss", "m-amb", "m-http"} {
			if _, ok := store.Manifest("tournament", id); ok {
				t.Errorf("unexpected manifest written for failed match %s", id)
			}
		}

		// 2) Match missing createdAt and null duration + missing X-RateLimit-Limit header.
		dataDirMeta := t.TempDir()
		telMeta := "https://cdn.invalid/telemetry/m-meta"
		matchSparse := []byte(fmt.Sprintf(
			`{"data":{"type":"match","id":"m-meta","attributes":{"shardId":"tournament","duration":null,"gameMode":"squad-fpp","mapName":"Baltic_Main"},"relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"a1","attributes":{"URL":%q}}]}`,
			telMeta,
		))
		repMeta, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDirMeta,
			RunID:   "meta-missing",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1")), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m-meta")), nil
					case "https://api.pubg.com/shards/tournament/matches/m-meta":
						return task005Resp(req, http.StatusOK, matchSparse), nil
					case telMeta:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(10)), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("metadata missing Run failed: %v", err)
		}
		metaRow := repMeta.Matrix.Row(tournament.StepMetadata)
		if !slices.Contains(metaRow.MissingFields, "data.attributes.createdAt") || !slices.Contains(metaRow.MissingFields, "data.attributes.duration") {
			t.Errorf("metadata missing_fields = %v, want createdAt and duration", metaRow.MissingFields)
		}
		if !slices.Contains(repMeta.Matrix.Row(tournament.StepQuota).MissingFields, "X-RateLimit-Limit") {
			t.Errorf("quota missing_fields = %v, want X-RateLimit-Limit", repMeta.Matrix.Row(tournament.StepQuota).MissingFields)
		}
	})

	t.Run("no_credential_forwarding_redirect_refusal_foreign_host_and_redaction", func(t *testing.T) {
		t.Setenv("PUBG_API_KEY", task005FakeAPIKey)

		// 1) Full flow with signed telemetry URL + HTTPS redirect: Authorization ONLY on Listing/Detail,
		//    never on match/telemetry/redirect; Referer stripped on redirect; no secret leaks on disk.
		dataDir := t.TempDir()
		counter := task005NewReqCounter()
		telURL1 := "https://cdn1.invalid/m1?sig=" + task005SignedSecret1
		telURL2 := "https://cdn2.invalid/m1?sig=" + task005SignedSecret2
		steamTel := "https://cdn1.invalid/s1?sig=" + task005SignedSecret1

		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "cred-iso",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Steam: []discovery.Record{
				{Shard: "steam", MatchID: "s1", Source: discovery.SourceSamplesFile, DiscoveredAt: t0},
			},
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case "https://api.pubg.com/shards/tournament/matches/m1":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m1", telURL1)), nil
					case telURL1:
						return task005Resp(req, http.StatusFound, nil, "Location", telURL2), nil
					case telURL2:
						return task005Resp(req, http.StatusOK, task005Gzip(t, task005MakeTelemetryJSON(42)), "Content-Encoding", "gzip"), nil
					case "https://api.pubg.com/shards/steam/matches/s1":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("steam", "s1", steamTel)), nil
					case steamTel:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(12)), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("credential isolation Run failed: %v", err)
		}
		if !rep.Complete {
			t.Errorf("credential isolation Complete = false, want true")
		}
		for _, rec := range counter.Records() {
			isKeyed := rec.URL == routes.Listing || rec.URL == routes.Detail("t1")
			if isKeyed {
				if rec.Auth != "Bearer "+task005FakeAPIKey {
					t.Errorf("keyed URL %s missing expected Bearer auth", rec.URL)
				}
			} else {
				if rec.Auth != "" {
					t.Errorf("credential leaked via Authorization header to %s", rec.URL)
				}
			}
			if rec.URL == telURL2 && rec.Referer != "" {
				t.Errorf("signed URL leaked via Referer header on telemetry redirect")
			}
		}
		task005AssertNoSecretsInDir(t, dataDir,
			[]string{task005FakeAPIKey},
			[]string{task005SignedSecret1, task005SignedSecret2},
		)

		// 2) Listing redirect 302 refused (target never contacted).
		dataDirRedir := t.TempDir()
		cRedir := task005NewReqCounter()
		repRedir, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDirRedir,
			RunID:   "redir-refused",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					cRedir.Record(req)
					if req.URL.String() == routes.Listing {
						return task005Resp(req, http.StatusFound, nil, "Location", "https://evil.invalid/steal"), nil
					}
					t.Errorf("redirect target must never be contacted: %s", req.URL.String())
					return nil, errors.New("redirect followed")
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("redirect refusal Run failed: %v", err)
		}
		if cRedir.Total() != 1 || repRedir.Matrix.Row(tournament.StepListing).Reasons[pubg.ReasonRedirectRefused] != 1 {
			t.Errorf("redirect refusal count=%d row=%+v", cRedir.Total(), repRedir.Matrix.Row(tournament.StepListing))
		}

		// 3) Detail route on foreign host rejected BEFORE sending any request (0 detail GETs).
		dataDirHost := t.TempDir()
		cHost := task005NewReqCounter()
		foreignRoutes := pubg.TournamentRoutes{
			Listing: routes.Listing,
			Detail:  func(id string) string { return "https://foreign.invalid/tournaments/" + id },
		}
		repHost, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDirHost,
			RunID:   "foreign-host",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  foreignRoutes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					cHost.Record(req)
					if req.URL.String() == routes.Listing {
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1")), nil
					}
					t.Errorf("foreign detail host must never be contacted: %s", req.URL.String())
					return nil, errors.New("foreign host contacted")
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("foreign host Run failed: %v", err)
		}
		if cHost.Total() != 1 || repHost.Matrix.Row(tournament.StepDetail).Reasons[pubg.ReasonRouteInvalid] != 1 {
			t.Errorf("foreign host requests=%d detail row=%+v", cHost.Total(), repHost.Matrix.Row(tournament.StepDetail))
		}

		// 4) Echoed API key in listing body and JSON-escaped API key in detail match ID are rejected and not stored.
		dataDirEcho := t.TempDir()
		escapedKey := `\u0053` + task005FakeAPIKey[1:] // JSON-escaped 'S' + remainder of key
		repEcho, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDirEcho,
			RunID:   "key-echo-detail",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1")), nil
					case routes.Detail("t1"):
						body := fmt.Sprintf(`{"data":{"type":"tournament","id":"t1","relationships":{"matches":{"data":[{"type":"match","id":"%s"}]}}}}`, escapedKey)
						return task005Resp(req, http.StatusOK, []byte(body)), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("key echo Run failed: %v", err)
		}
		if repEcho.Matrix.Row(tournament.StepDetail).Reasons[pubg.ReasonInvalidSchema] != 1 {
			t.Errorf("escaped key detail row = %+v, want invalid_schema", repEcho.Matrix.Row(tournament.StepDetail))
		}
		if _, err := os.Stat(filepath.Join(dataDirEcho, "bronze", "tournaments", "details", "t1", "key-echo-detail.json")); !os.IsNotExist(err) {
			t.Errorf("detail containing echoed API key must not be persisted")
		}
		task005AssertNoSecretsInDir(t, dataDirEcho, []string{task005FakeAPIKey, escapedKey}, nil)
	})

	t.Run("counterexample_unicode_escaped_key_in_extra_fields_and_object_keys", func(t *testing.T) {
		escapedKey := `\u0053` + task005FakeAPIKey[1:] // decodes to task005FakeAPIKey
		cases := []struct {
			name        string
			isListing   bool
			listingBody []byte
			detailBody  []byte
		}{
			{
				name:        "listing_escaped_key_in_meta_note",
				isListing:   true,
				listingBody: []byte(fmt.Sprintf(`{"meta":{"note":"leaked-%s-end"},"data":[{"type":"tournament","id":"t1"}]}`, escapedKey)),
			},
			{
				name:        "listing_escaped_key_in_field_name",
				isListing:   true,
				listingBody: []byte(fmt.Sprintf(`{"meta":{"%s":"v"},"data":[{"type":"tournament","id":"t1"}]}`, escapedKey)),
			},
			{
				name:        "detail_escaped_key_in_attributes_note",
				isListing:   false,
				listingBody: task005MakeListingJSON("t1"),
				detailBody: []byte(fmt.Sprintf(
					`{"data":{"type":"tournament","id":"t1","attributes":{"note":"prefix-%s-suffix"},"relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}}}`,
					escapedKey,
				)),
			},
			{
				name:        "detail_escaped_key_in_field_name",
				isListing:   false,
				listingBody: task005MakeListingJSON("t1"),
				detailBody: []byte(fmt.Sprintf(
					`{"data":{"type":"tournament","id":"t1","attributes":{"%s":true},"relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}}}`,
					escapedKey,
				)),
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				counter := task005NewReqCounter()
				runID := "escaped-" + tc.name

				rep, err := tournament.Run(context.Background(), tournament.Options{
					DataDir: dataDir,
					RunID:   runID,
					Shard:   "tournament",
					APIKey:  task005FakeAPIKey,
					Routes:  routes,
					Collector: collector.Options{
						Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
							counter.Record(req)
							switch req.URL.String() {
							case routes.Listing:
								return task005Resp(req, http.StatusOK, tc.listingBody), nil
							case routes.Detail("t1"):
								if tc.isListing {
									return nil, errors.New("detail must not be requested when listing echoes secret")
								}
								return task005Resp(req, http.StatusOK, tc.detailBody), nil
							default:
								return nil, fmt.Errorf("unexpected follow-up request after echoed secret: %s", req.URL.String())
							}
						}),
						Clock: task005NewFakeClock(t0),
					},
				})
				if err != nil {
					t.Fatalf("%s Run failed unexpectedly: %v", tc.name, err)
				}
				if rep.Complete {
					t.Errorf("%s Complete = true, want false", tc.name)
				}
				if tc.isListing {
					if counter.Total() != 1 {
						t.Errorf("%s requests = %d, want 1", tc.name, counter.Total())
					}
					if rep.Matrix.Row(tournament.StepListing).Reasons[pubg.ReasonInvalidSchema] != 1 {
						t.Errorf("%s listing row = %+v, want invalid_schema", tc.name, rep.Matrix.Row(tournament.StepListing))
					}
					for _, p := range []string{
						filepath.Join(dataDir, "bronze", "tournaments", "listings", runID+".json"),
						filepath.Join(dataDir, "bronze", "tournaments", "listings", runID+".manifest.json"),
					} {
						if _, err := os.Stat(p); !os.IsNotExist(err) {
							t.Errorf("%s must not persist listing file or sidecar %s", tc.name, p)
						}
					}
				} else {
					if counter.Total() != 2 {
						t.Errorf("%s requests = %d, want 2 (no match GET)", tc.name, counter.Total())
					}
					if rep.Matrix.Row(tournament.StepDetail).Reasons[pubg.ReasonInvalidSchema] != 1 {
						t.Errorf("%s detail row = %+v, want invalid_schema", tc.name, rep.Matrix.Row(tournament.StepDetail))
					}
					for _, p := range []string{
						filepath.Join(dataDir, "bronze", "tournaments", "details", "t1", runID+".json"),
						filepath.Join(dataDir, "bronze", "tournaments", "details", "t1", runID+".manifest.json"),
					} {
						if _, err := os.Stat(p); !os.IsNotExist(err) {
							t.Errorf("%s must not persist detail file or sidecar %s", tc.name, p)
						}
					}
				}
				task005AssertNoSecretsInDir(t, dataDir, []string{task005FakeAPIKey, escapedKey}, nil)
			})
		}
	})
}

// TestTask005AC3_FullCollectorManifestRerunZeroGETAndSteamFallback verifies AC3 & F005:
//   - Full mock branch runs through collector, validates Bronze manifests,
//     listing/detail sidecars, and sources.jsonl.
//   - Rerun (both tournament.Rerun and CLI collect) issues 0 HTTP GETs, reports
//     skipped with attempts=0, preserves Bronze files, verifies original discovery
//     evidence (Complete=true when complete, Complete=false when incomplete/missing),
//     and quarantines tampered or missing provenance links.
//   - Missing tournament branches (F005 detail 401 and asset 404) preserve Steam
//     fallback without attaching tournament metadata; steam shard is refused for
//     tournament matches; Steam CLI discovery remains unchanged.
func TestTask005AC3_FullCollectorManifestRerunZeroGETAndSteamFallback(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	routes := task005Routes()

	t.Run("full_mock_run_manifests_sidecars_and_zero_get_rerun", func(t *testing.T) {
		dataDir := t.TempDir()
		clock := task005NewFakeClock(t0)
		counter := task005NewReqCounter()

		listingBody := task005MakeListingJSON("t1")
		detailBody := task005MakeDetailJSON("t1", "m1", "m2")
		telURL1 := "https://cdn.invalid/t/m1"
		telURL2 := "https://cdn.invalid/t/m2"
		steamTelURL := "https://cdn.invalid/s/s1"
		matchBody1 := task005MakeMatchJSON("tournament", "m1", telURL1)
		matchBody2 := task005MakeMatchJSON("tournament", "m2", telURL2)
		telBody1 := task005MakeTelemetryJSON(10)
		telBody2 := task005MakeTelemetryJSON(20)
		steamMatchBody := task005MakeMatchJSON("steam", "s1", steamTelURL)
		steamTelBody := task005MakeTelemetryJSON(30)

		steamRecs := []discovery.Record{
			{Shard: "steam", MatchID: "s1", Source: discovery.SourceSamplesFile, DiscoveredAt: t0},
		}

		rep1, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "run-full-1",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Steam:   steamRecs,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, listingBody, "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, detailBody, "X-RateLimit-Limit", "10"), nil
					case "https://api.pubg.com/shards/tournament/matches/m1":
						return task005Resp(req, http.StatusOK, matchBody1), nil
					case "https://api.pubg.com/shards/tournament/matches/m2":
						return task005Resp(req, http.StatusOK, matchBody2), nil
					case telURL1:
						return task005Resp(req, http.StatusOK, telBody1), nil
					case telURL2:
						return task005Resp(req, http.StatusOK, task005Gzip(t, telBody2), "Content-Encoding", "gzip"), nil
					case "https://api.pubg.com/shards/steam/matches/s1":
						return task005Resp(req, http.StatusOK, steamMatchBody), nil
					case steamTelURL:
						return task005Resp(req, http.StatusOK, steamTelBody), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock:  clock,
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("full mock Run failed: %v", err)
		}
		if !rep1.Complete {
			t.Errorf("full mock Run Complete = false, want true")
		}
		// 1 listing + 1 detail + 2 tourney matches + 2 tourney telemetries + 1 steam match + 1 steam telemetry = 8.
		if counter.Total() != 8 {
			t.Errorf("full mock Run requests = %d, want 8", counter.Total())
		}
		if rep1.Tournament.Summary.UniqueIDs != 2 || rep1.Tournament.Summary.Complete != 2 || rep1.Tournament.Summary.Failed != 0 {
			t.Errorf("tournament summary = %+v", rep1.Tournament.Summary)
		}
		if rep1.Steam.Summary.UniqueIDs != 1 || rep1.Steam.Summary.Complete != 1 || rep1.Steam.Summary.Failed != 0 {
			t.Errorf("steam summary = %+v", rep1.Steam.Summary)
		}

		// Verify Bronze files, manifests, and permissions.
		task005AssertManifestValid(t, dataDir, "tournament", "m1", matchBody1, telBody1)
		task005AssertManifestValid(t, dataDir, "tournament", "m2", matchBody2, telBody2)
		task005AssertManifestValid(t, dataDir, "steam", "s1", steamMatchBody, steamTelBody)
		task005AssertNoTempEntries(t, dataDir, "tournament")
		task005AssertNoTempEntries(t, dataDir, "steam")

		// Verify listing raw + sidecar checksums.
		listingPath := filepath.Join(dataDir, "bronze", "tournaments", "listings", "run-full-1.json")
		gotListing, err := os.ReadFile(listingPath)
		if err != nil || !bytes.Equal(gotListing, listingBody) {
			t.Fatalf("listing raw mismatch: err=%v", err)
		}
		var listMeta storage.ListingManifest
		sidecarListing, err := os.ReadFile(filepath.Join(dataDir, "bronze", "tournaments", "listings", "run-full-1.manifest.json"))
		if err != nil || json.Unmarshal(sidecarListing, &listMeta) != nil {
			t.Fatalf("read/decode listing sidecar: %v", err)
		}
		if listMeta.SchemaVersion != storage.SchemaVersion || listMeta.Evidence != tournament.EvidenceMock ||
			listMeta.Bytes != int64(len(listingBody)) || listMeta.SHA256 != task005SHA256Hex(listingBody) {
			t.Errorf("listing sidecar = %+v", listMeta)
		}

		// Snapshot manifest bytes before rerun to ensure byte-for-byte preservation.
		store := storage.New(dataDir)
		m1ManifestBefore, err := store.Read(storage.Manifests, "tournament", "m1")
		if err != nil {
			t.Fatalf("read m1 manifest: %v", err)
		}

		// Verify sources.jsonl has 2 tournament + 1 steam line.
		sources1 := task005ReadSources(t, dataDir, "run-full-1")
		if len(sources1) != 3 {
			t.Fatalf("sources1 count = %d, want 3", len(sources1))
		}

		// Rerun with strict zero-GET transport: must make 0 HTTP GETs and report Complete=true.
		rerunCounter := task005NewReqCounter()
		rep2, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "run-full-2",
			Shard:   "tournament",
			Steam:   steamRecs,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					rerunCounter.Record(req)
					t.Errorf("zero-GET rerun unexpectedly issued HTTP %s %s", req.Method, req.URL.String())
					return nil, errors.New("network not allowed on rerun")
				}),
				Clock: task005NewFakeClock(t0.Add(time.Minute)),
			},
		}, "run-full-1")
		if err != nil {
			t.Fatalf("tournament.Rerun failed: %v", err)
		}
		if rerunCounter.Total() != 0 {
			t.Errorf("rerun HTTP requests = %d, want 0", rerunCounter.Total())
		}
		if !rep2.Complete {
			t.Errorf("rerun of complete F005 run Complete = false, want true")
		}
		if rep2.Tournament.Summary.UniqueIDs != 2 || rep2.Tournament.Summary.Skipped != 2 ||
			rep2.Tournament.Summary.Attempted != 0 || rep2.Tournament.Summary.Complete != 0 {
			t.Errorf("rerun tournament summary = %+v, want 2 skipped and 0 attempted", rep2.Tournament.Summary)
		}
		for _, r := range rep2.Tournament.Results {
			if r.Outcome != pubg.OutcomeSkipped || r.Attempts != 0 {
				t.Errorf("rerun result = %+v, want skipped attempts=0", r)
			}
		}
		if rep2.Steam.Summary.UniqueIDs != 1 || rep2.Steam.Summary.Skipped != 1 || rep2.Steam.Summary.Attempted != 0 {
			t.Errorf("rerun steam summary = %+v, want 1 skipped and 0 attempted", rep2.Steam.Summary)
		}
		m2 := task005ReadMatrix(t, dataDir, "run-full-2")
		task005AssertAll12Steps(t, m2, tournament.EvidenceMock)
		for _, step := range []string{tournament.StepListing, tournament.StepDetail, tournament.StepRelationships, tournament.StepMatchIDs} {
			if row := m2.Row(step); row.Requests != 0 || row.Reasons[tournament.ReasonReusedSnapshot] != 1 {
				t.Errorf("rerun step %s = %+v, want requests=0 reused_snapshot=1", step, row)
			}
		}
		for _, step := range []string{tournament.StepListing, tournament.StepDetail, tournament.StepRelationships} {
			if row := m2.Row(step); row.Reused != 1 || row.Requests != 0 || row.Conclusion != tournament.Observed {
				t.Errorf("rerun discovery step %s = %+v, want reused=1 requests=0 observed", step, row)
			}
		}
		for _, step := range []string{tournament.StepMatchIDs, tournament.StepMatch, tournament.StepAsset, tournament.StepTelemetry} {
			if row := m2.Row(step); row.Reused != 2 || row.Requests != 0 || row.Conclusion != tournament.Observed {
				t.Errorf("rerun step %s = %+v, want reused=2 requests=0 observed", step, row)
			}
		}
		sources2 := task005ReadSources(t, dataDir, "run-full-2")
		if len(sources2) != 3 {
			t.Fatalf("rerun sources count = %d, want 3", len(sources2))
		}
		for _, s := range sources2 {
			if s.Shard == "tournament" {
				if s.TournamentID == nil || *s.TournamentID != "t1" || s.TournamentPath == nil || *s.TournamentPath != storage.DetailPath("t1", "run-full-1") {
					t.Errorf("rerun tournament source lost provenance: %+v", s)
				}
			}
		}
		m1ManifestAfter, err := store.Read(storage.Manifests, "tournament", "m1")
		if err != nil || !bytes.Equal(m1ManifestBefore, m1ManifestAfter) {
			t.Errorf("m1 manifest changed on rerun")
		}

		// Also verify compiled CLI collect rerun exits 0 with 0 network calls.
		snapPath := filepath.Join(dataDir, "runs", "run-full-1", "ids.jsonl")
		cliRes := runCollector(t, dataDir, task005BrokenProxyEnv(),
			"collect", "--snapshot", snapPath, "--data-dir", dataDir, "--run-id", "run-full-cli-rerun",
		)
		if cliRes.ExitCode != 0 {
			t.Fatalf("CLI collect rerun failed: exit=%d stdout=%q stderr=%q", cliRes.ExitCode, cliRes.Stdout, cliRes.Stderr)
		}
		sumRaw, err := os.ReadFile(collector.SummaryPath(dataDir, "run-full-cli-rerun"))
		if err != nil {
			t.Fatalf("read CLI rerun summary: %v", err)
		}
		var cliSum collector.Summary
		if err := json.Unmarshal(sumRaw, &cliSum); err != nil {
			t.Fatalf("decode CLI rerun summary: %v", err)
		}
		if cliSum.UniqueIDs != 2 || cliSum.Skipped != 2 || cliSum.Attempted != 0 {
			t.Errorf("CLI rerun summary = %+v, want 2 skipped 0 attempted", cliSum)
		}
	})

	t.Run("counterexample_rerun_complete_false_when_discovery_incomplete_or_missing", func(t *testing.T) {
		zeroNet := func(t *testing.T, counter *task005ReqCounter) http.RoundTripper {
			return task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				counter.Record(req)
				t.Errorf("zero-GET rerun unexpectedly issued %s %s", req.Method, req.URL.String())
				return nil, errors.New("network not allowed on rerun")
			})
		}

		// 1) Missing Bronze listing document -> Complete=false on rerun.
		t.Run("missing_listing_document", func(t *testing.T) {
			dataDir := t.TempDir()
			task005SeedTwoTournamentRun(t, dataDir, "orig-run", t0)
			if err := os.Remove(filepath.Join(dataDir, "bronze", "tournaments", "listings", "orig-run.json")); err != nil {
				t.Fatalf("remove listing: %v", err)
			}
			counter := task005NewReqCounter()
			rep, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir:   dataDir,
				RunID:     "rerun-no-listing",
				Shard:     "tournament",
				Collector: collector.Options{Transport: zeroNet(t, counter), Clock: task005NewFakeClock(t0.Add(time.Minute))},
			}, "orig-run")
			if err != nil {
				t.Fatalf("Rerun with missing listing returned unexpected error: %v", err)
			}
			if counter.Total() != 0 {
				t.Errorf("requests = %d, want 0", counter.Total())
			}
			if rep.Complete {
				t.Errorf("rerun with missing listing Complete = true, want false")
			}
			listRow := rep.Matrix.Row(tournament.StepListing)
			if listRow.Reused != 0 || listRow.Conclusion != tournament.Unknown || listRow.Reasons[tournament.ReasonEvidenceUnproven] != 1 {
				t.Errorf("listing row = %+v, want reused=0 unknown evidence_unproven=1", listRow)
			}
		})

		// 2) Corrupt Bronze listing checksum -> Complete=false on rerun.
		t.Run("corrupt_listing_checksum", func(t *testing.T) {
			dataDir := t.TempDir()
			task005SeedTwoTournamentRun(t, dataDir, "orig-run", t0)
			listPath := filepath.Join(dataDir, "bronze", "tournaments", "listings", "orig-run.json")
			if err := os.WriteFile(listPath, []byte(`{"data":[]}`), 0o600); err != nil {
				t.Fatalf("tamper listing: %v", err)
			}
			counter := task005NewReqCounter()
			rep, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir:   dataDir,
				RunID:     "rerun-bad-listing",
				Shard:     "tournament",
				Collector: collector.Options{Transport: zeroNet(t, counter), Clock: task005NewFakeClock(t0.Add(time.Minute))},
			}, "orig-run")
			if err != nil {
				t.Fatalf("Rerun with corrupt listing returned unexpected error: %v", err)
			}
			if counter.Total() != 0 {
				t.Errorf("requests = %d, want 0", counter.Total())
			}
			if rep.Complete {
				t.Errorf("rerun with corrupt listing Complete = true, want false")
			}
			listRow := rep.Matrix.Row(tournament.StepListing)
			if listRow.Reused != 0 || listRow.Conclusion != tournament.Unknown || listRow.Reasons[tournament.ReasonEvidenceUnproven] != 1 {
				t.Errorf("listing row = %+v, want reused=0 unknown evidence_unproven=1", listRow)
			}
		})

		// 3) Rerun of a partial original run (t1 succeeded, t2 returned 401) must stay Complete=false.
		t.Run("partial_original_run_stays_incomplete", func(t *testing.T) {
			dataDir := t.TempDir()
			tel1 := "https://cdn.invalid/t/m1-partial"
			rep1, err := tournament.Run(context.Background(), tournament.Options{
				DataDir: dataDir,
				RunID:   "orig-partial",
				Shard:   "tournament",
				APIKey:  task005FakeAPIKey,
				Routes:  routes,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						switch req.URL.String() {
						case routes.Listing:
							return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1", "t2"), "X-RateLimit-Limit", "10"), nil
						case routes.Detail("t1"):
							return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
						case routes.Detail("t2"):
							return task005Resp(req, http.StatusUnauthorized, []byte(`{"errors":[{"title":"Unauthorized"}]}`)), nil
						case "https://api.pubg.com/shards/tournament/matches/m1":
							return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m1", tel1)), nil
						case tel1:
							return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(11)), nil
						default:
							return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
						}
					}),
					Clock: task005NewFakeClock(t0),
				},
			})
			if err != nil {
				t.Fatalf("partial Run failed: %v", err)
			}
			if rep1.Complete {
				t.Fatalf("partial Run Complete = true, want false")
			}

			counter := task005NewReqCounter()
			rep2, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir:   dataDir,
				RunID:     "rerun-partial",
				Shard:     "tournament",
				Collector: collector.Options{Transport: zeroNet(t, counter), Clock: task005NewFakeClock(t0.Add(time.Minute))},
			}, "orig-partial")
			if err != nil {
				t.Fatalf("partial Rerun failed: %v", err)
			}
			if counter.Total() != 0 {
				t.Errorf("partial rerun requests = %d, want 0", counter.Total())
			}
			if rep2.Complete {
				t.Errorf("rerun of partial original run Complete = true, want false")
			}
			if rep2.Tournament.Summary.Skipped != 1 || rep2.Tournament.Summary.Attempted != 0 {
				t.Errorf("partial rerun summary = %+v, want 1 skipped 0 attempted", rep2.Tournament.Summary)
			}
			if r := rep2.Matrix.Row(tournament.StepDetail); r.Reused != 1 || r.Reasons[tournament.ReasonEvidenceUnproven] != 1 {
				t.Errorf("partial rerun detail row = %+v, want reused=1 evidence_unproven=1", r)
			}
			sources := task005ReadSources(t, dataDir, "rerun-partial")
			if len(sources) != 1 || sources[0].MatchID != "m1" || sources[0].TournamentID == nil || *sources[0].TournamentID != "t1" {
				t.Errorf("partial rerun sources = %+v, want m1 linked to t1", sources)
			}
		})
	})

	t.Run("counterexample_tampered_detail_provenance_and_missing_sidecar_quarantined", func(t *testing.T) {
		zeroNet := func(t *testing.T, counter *task005ReqCounter) http.RoundTripper {
			return task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				counter.Record(req)
				t.Errorf("zero-GET rerun unexpectedly issued %s %s", req.Method, req.URL.String())
				return nil, errors.New("network not allowed on rerun")
			})
		}

		// 1) Tamper t1 sidecar match_keys to claim m2 (leaving t1 raw JSON/SHA-256 intact)
		//    and remove t2 sidecar: m2 must NEVER be misattributed to t1.
		t.Run("tampered_sidecar_a_and_removed_sidecar_b", func(t *testing.T) {
			dataDir := t.TempDir()
			task005SeedTwoTournamentRun(t, dataDir, "orig-run", t0)

			sidecar1Path := filepath.Join(dataDir, "bronze", "tournaments", "details", "t1", "orig-run.manifest.json")
			raw1, err := os.ReadFile(sidecar1Path)
			if err != nil {
				t.Fatalf("read t1 sidecar: %v", err)
			}
			var dm storage.DetailManifest
			if err := json.Unmarshal(raw1, &dm); err != nil {
				t.Fatalf("unmarshal t1 sidecar: %v", err)
			}
			dm.MatchKeys = append(dm.MatchKeys, storage.MatchKey{Shard: "tournament", MatchID: "m2"})
			tampered1, err := json.Marshal(dm)
			if err != nil {
				t.Fatalf("marshal tampered t1 sidecar: %v", err)
			}
			if err := os.WriteFile(sidecar1Path, append(tampered1, '\n'), 0o600); err != nil {
				t.Fatalf("write tampered t1 sidecar: %v", err)
			}
			sidecar2Path := filepath.Join(dataDir, "bronze", "tournaments", "details", "t2", "orig-run.manifest.json")
			if err := os.Remove(sidecar2Path); err != nil {
				t.Fatalf("remove t2 sidecar: %v", err)
			}

			counter := task005NewReqCounter()
			rep, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir:   dataDir,
				RunID:     "rerun-tamper-both",
				Shard:     "tournament",
				Collector: collector.Options{Transport: zeroNet(t, counter), Clock: task005NewFakeClock(t0.Add(time.Minute))},
			}, "orig-run")
			if err != nil {
				t.Fatalf("Rerun failed unexpectedly: %v", err)
			}
			if counter.Total() != 0 || rep.Complete {
				t.Errorf("requests=%d complete=%v, want 0 and false", counter.Total(), rep.Complete)
			}
			sources := task005ReadSources(t, dataDir, "rerun-tamper-both")
			if len(sources) != 2 {
				t.Fatalf("sources len = %d, want 2", len(sources))
			}
			for _, s := range sources {
				if s.TournamentID != nil || s.TournamentPath != nil {
					t.Errorf("unproven/tampered match %s must not be attributed to any tournament, got %+v", s.MatchID, s)
				}
			}
			if rep.Matrix.Row(tournament.StepDetail).Reasons[tournament.ReasonEvidenceUnproven] != 1 {
				t.Errorf("detail row = %+v, want evidence_unproven=1", rep.Matrix.Row(tournament.StepDetail))
			}
			if rep.Matrix.Row(tournament.StepRelationships).Reasons[tournament.ReasonEvidenceUnproven] < 1 {
				t.Errorf("relationships row = %+v, want evidence_unproven>=1", rep.Matrix.Row(tournament.StepRelationships))
			}
		})

		// 2) Tamper ONLY t1 sidecar match_keys while t2 remains intact:
		//    m1 is quarantined to null, intact m2 preserves t2 provenance, Complete=false.
		t.Run("tampered_sidecar_a_only_keeps_intact_b", func(t *testing.T) {
			dataDir := t.TempDir()
			task005SeedTwoTournamentRun(t, dataDir, "orig-run", t0)

			sidecar1Path := filepath.Join(dataDir, "bronze", "tournaments", "details", "t1", "orig-run.manifest.json")
			raw1, err := os.ReadFile(sidecar1Path)
			if err != nil {
				t.Fatalf("read t1 sidecar: %v", err)
			}
			var dm storage.DetailManifest
			if err := json.Unmarshal(raw1, &dm); err != nil {
				t.Fatalf("unmarshal t1 sidecar: %v", err)
			}
			dm.MatchKeys = append(dm.MatchKeys, storage.MatchKey{Shard: "tournament", MatchID: "m-fake"})
			tampered1, err := json.Marshal(dm)
			if err != nil {
				t.Fatalf("marshal tampered t1 sidecar: %v", err)
			}
			if err := os.WriteFile(sidecar1Path, append(tampered1, '\n'), 0o600); err != nil {
				t.Fatalf("write tampered t1 sidecar: %v", err)
			}

			counter := task005NewReqCounter()
			rep, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir:   dataDir,
				RunID:     "rerun-tamper-a",
				Shard:     "tournament",
				Collector: collector.Options{Transport: zeroNet(t, counter), Clock: task005NewFakeClock(t0.Add(time.Minute))},
			}, "orig-run")
			if err != nil {
				t.Fatalf("Rerun failed unexpectedly: %v", err)
			}
			if counter.Total() != 0 || rep.Complete {
				t.Errorf("requests=%d complete=%v, want 0 and false", counter.Total(), rep.Complete)
			}
			sources := task005ReadSources(t, dataDir, "rerun-tamper-a")
			byMatch := map[string]tournament.Source{}
			for _, s := range sources {
				byMatch[s.MatchID] = s
			}
			if len(byMatch) != 2 {
				t.Fatalf("sources len = %d, want 2", len(byMatch))
			}
			if s := byMatch["m1"]; s.TournamentID != nil || s.TournamentPath != nil {
				t.Errorf("m1 with tampered t1 sidecar must be quarantined, got %+v", s)
			}
			if s := byMatch["m2"]; s.TournamentID == nil || *s.TournamentID != "t2" ||
				s.TournamentPath == nil || *s.TournamentPath != storage.DetailPath("t2", "orig-run") {
				t.Errorf("intact m2 should keep t2 provenance, got %+v", s)
			}
			if rep.Matrix.Row(tournament.StepRelationships).Reasons[tournament.ReasonEvidenceUnproven] < 1 {
				t.Errorf("relationships row = %+v, want evidence_unproven>=1", rep.Matrix.Row(tournament.StepRelationships))
			}
		})

		// 3) Remove ONLY t2 sidecar: missing detail could have claimed any match, so both isolated.
		t.Run("missing_sidecar_b_only_isolates_unproven_links", func(t *testing.T) {
			dataDir := t.TempDir()
			task005SeedTwoTournamentRun(t, dataDir, "orig-run", t0)
			if err := os.Remove(filepath.Join(dataDir, "bronze", "tournaments", "details", "t2", "orig-run.manifest.json")); err != nil {
				t.Fatalf("remove t2 sidecar: %v", err)
			}

			counter := task005NewReqCounter()
			rep, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir:   dataDir,
				RunID:     "rerun-missing-b",
				Shard:     "tournament",
				Collector: collector.Options{Transport: zeroNet(t, counter), Clock: task005NewFakeClock(t0.Add(time.Minute))},
			}, "orig-run")
			if err != nil {
				t.Fatalf("Rerun failed unexpectedly: %v", err)
			}
			if counter.Total() != 0 || rep.Complete {
				t.Errorf("requests=%d complete=%v, want 0 and false", counter.Total(), rep.Complete)
			}
			sources := task005ReadSources(t, dataDir, "rerun-missing-b")
			if len(sources) != 2 {
				t.Fatalf("sources len = %d, want 2", len(sources))
			}
			for _, s := range sources {
				if s.TournamentID != nil || s.TournamentPath != nil {
					t.Errorf("when detail t2 is lost, match %s must not claim unique owner, got %+v", s.MatchID, s)
				}
			}
			if rep.Matrix.Row(tournament.StepDetail).Reasons[tournament.ReasonEvidenceUnproven] != 1 {
				t.Errorf("detail row = %+v, want evidence_unproven=1", rep.Matrix.Row(tournament.StepDetail))
			}
		})

		// 4) Forged detail data.id with recomputed matching sidecar SHA-256 must still be rejected on re-parse.
		t.Run("forged_detail_id_with_matching_checksum_quarantined", func(t *testing.T) {
			dataDir := t.TempDir()
			task005SeedTwoTournamentRun(t, dataDir, "orig-run", t0)

			detail1Path := filepath.Join(dataDir, "bronze", "tournaments", "details", "t1", "orig-run.json")
			sidecar1Path := filepath.Join(dataDir, "bronze", "tournaments", "details", "t1", "orig-run.manifest.json")
			forgedDoc := task005MakeDetailJSON("t-forged", "m1")
			if err := os.WriteFile(detail1Path, forgedDoc, 0o600); err != nil {
				t.Fatalf("write forged detail: %v", err)
			}
			rawSidecar, err := os.ReadFile(sidecar1Path)
			if err != nil {
				t.Fatalf("read t1 sidecar: %v", err)
			}
			var dm storage.DetailManifest
			if err := json.Unmarshal(rawSidecar, &dm); err != nil {
				t.Fatalf("unmarshal t1 sidecar: %v", err)
			}
			dm.Bytes = int64(len(forgedDoc))
			dm.SHA256 = task005SHA256Hex(forgedDoc)
			updatedSidecar, err := json.Marshal(dm)
			if err != nil {
				t.Fatalf("marshal updated sidecar: %v", err)
			}
			if err := os.WriteFile(sidecar1Path, append(updatedSidecar, '\n'), 0o600); err != nil {
				t.Fatalf("write updated sidecar: %v", err)
			}

			counter := task005NewReqCounter()
			rep, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir:   dataDir,
				RunID:     "rerun-forged-id",
				Shard:     "tournament",
				Collector: collector.Options{Transport: zeroNet(t, counter), Clock: task005NewFakeClock(t0.Add(time.Minute))},
			}, "orig-run")
			if err != nil {
				t.Fatalf("Rerun failed unexpectedly: %v", err)
			}
			if counter.Total() != 0 || rep.Complete {
				t.Errorf("requests=%d complete=%v, want 0 and false", counter.Total(), rep.Complete)
			}
			sources := task005ReadSources(t, dataDir, "rerun-forged-id")
			if len(sources) != 2 {
				t.Fatalf("sources len = %d, want 2", len(sources))
			}
			for _, s := range sources {
				if s.TournamentID != nil || s.TournamentPath != nil {
					t.Errorf("forged detail data.id must quarantine match %s, got %+v", s.MatchID, s)
				}
			}
			if rep.Matrix.Row(tournament.StepDetail).Reasons[tournament.ReasonEvidenceUnproven] != 1 {
				t.Errorf("detail row = %+v, want evidence_unproven=1", rep.Matrix.Row(tournament.StepDetail))
			}
		})

		// 5) Corrupt raw detail bytes without matching sidecar checksum fails Rerun without writing sources.jsonl.
		t.Run("corrupt_detail_document_checksum_fails_rerun", func(t *testing.T) {
			dataDir := t.TempDir()
			task005SeedTwoTournamentRun(t, dataDir, "orig-run", t0)
			detail1Path := filepath.Join(dataDir, "bronze", "tournaments", "details", "t1", "orig-run.json")
			if err := os.WriteFile(detail1Path, task005MakeDetailJSON("t1", "m1", "m2"), 0o600); err != nil {
				t.Fatalf("corrupt detail doc: %v", err)
			}

			counter := task005NewReqCounter()
			rep, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir:   dataDir,
				RunID:     "rerun-bad-detail-sha",
				Shard:     "tournament",
				Collector: collector.Options{Transport: zeroNet(t, counter), Clock: task005NewFakeClock(t0.Add(time.Minute))},
			}, "orig-run")
			if err == nil {
				t.Fatalf("expected checksum error for tampered detail document, got nil")
			}
			if counter.Total() != 0 || rep.Complete {
				t.Errorf("requests=%d complete=%v, want 0 and false", counter.Total(), rep.Complete)
			}
			if _, statErr := os.Stat(storage.SourcesPath(dataDir, "rerun-bad-detail-sha")); !os.IsNotExist(statErr) {
				t.Errorf("sources.jsonl must not be written when detail checksum verification fails")
			}
		})
	})

	t.Run("f005_detail_401_and_asset_404_preserve_unchanged_steam_fallback", func(t *testing.T) {
		// 1) F005: Detail 401 -> tournament missing, Steam fallback succeeds untagged.
		dataDir1 := t.TempDir()
		steamTel1 := "https://cdn.invalid/steam/s1"
		steamMatch1 := task005MakeMatchJSON("steam", "s1", steamTel1)
		steamTelBody1 := task005MakeTelemetryJSON(18)

		rep1, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir1,
			RunID:   "f005-detail-401",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Steam: []discovery.Record{
				{Shard: "steam", MatchID: "s1", Source: discovery.SourceSamplesFile, DiscoveredAt: t0},
			},
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1")), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusUnauthorized, []byte(`{"errors":[{"title":"Unauthorized"}]}`)), nil
					case "https://api.pubg.com/shards/steam/matches/s1":
						return task005Resp(req, http.StatusOK, steamMatch1), nil
					case steamTel1:
						return task005Resp(req, http.StatusOK, steamTelBody1), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("F005 detail 401 Run failed: %v", err)
		}
		if rep1.Complete || len(rep1.Records) != 0 {
			t.Errorf("F005 detail 401 complete=%v records=%d, want false and 0", rep1.Complete, len(rep1.Records))
		}
		if rep1.Matrix.Row(tournament.StepDetail).Reasons[pubg.ReasonUnauthorized] != 1 {
			t.Errorf("F005 detail 401 row = %+v", rep1.Matrix.Row(tournament.StepDetail))
		}
		if rep1.Steam.Summary.Complete != 1 {
			t.Errorf("Steam fallback summary = %+v, want 1 complete", rep1.Steam.Summary)
		}
		task005AssertManifestValid(t, dataDir1, "steam", "s1", steamMatch1, steamTelBody1)
		sources1 := task005ReadSources(t, dataDir1, "f005-detail-401")
		if len(sources1) != 1 || sources1[0].Shard != "steam" || sources1[0].SourceType != "steam" ||
			sources1[0].DiscoveryMethod != "samples" || sources1[0].TournamentID != nil || sources1[0].TournamentPath != nil ||
			sources1[0].RunID != "f005-detail-401"+tournament.SteamSuffix {
			t.Errorf("Steam fallback source must not carry tournament label: %+v", sources1)
		}

		// 2) F005: Asset 404 -> tournament telemetry fails (no manifest), Steam fallback succeeds untagged.
		dataDir2 := t.TempDir()
		tourneyTel404 := "https://cdn.invalid/t/m404"
		steamTel2 := "https://cdn.invalid/steam/s2"
		steamMatch2 := task005MakeMatchJSON("steam", "s2", steamTel2)
		steamTelBody2 := task005MakeTelemetryJSON(22)
		c2 := task005NewReqCounter()

		rep2, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir2,
			RunID:   "f005-asset-404",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Steam: []discovery.Record{
				{Shard: "steam", MatchID: "s2", Source: discovery.SourceIDsFile, DiscoveredAt: t0},
			},
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					c2.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1")), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m404")), nil
					case "https://api.pubg.com/shards/tournament/matches/m404":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m404", tourneyTel404)), nil
					case tourneyTel404:
						return task005Resp(req, http.StatusNotFound, []byte("not found")), nil
					case "https://api.pubg.com/shards/steam/matches/s2":
						return task005Resp(req, http.StatusOK, steamMatch2), nil
					case steamTel2:
						return task005Resp(req, http.StatusOK, steamTelBody2), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("F005 asset 404 Run failed: %v", err)
		}
		if rep2.Complete || rep2.Tournament.Summary.Failed != 1 || c2.Count(tourneyTel404) != 1 {
			t.Errorf("F005 asset 404 complete=%v failed=%d tel404Calls=%d", rep2.Complete, rep2.Tournament.Summary.Failed, c2.Count(tourneyTel404))
		}
		if r := rep2.Matrix.Row(tournament.StepTelemetry); r.HTTPStatus["404"] != 1 || r.Reasons["http_404"] != 1 || r.Conclusion != tournament.Unknown {
			t.Errorf("F005 asset 404 telemetry row = %+v", r)
		}
		if _, ok := storage.New(dataDir2).Manifest("tournament", "m404"); ok {
			t.Errorf("failed asset 404 match must not have a manifest")
		}
		task005AssertManifestValid(t, dataDir2, "steam", "s2", steamMatch2, steamTelBody2)
		sources2 := task005ReadSources(t, dataDir2, "f005-asset-404")
		if len(sources2) != 1 || sources2[0].MatchID != "s2" || sources2[0].SourceType != "steam" ||
			sources2[0].DiscoveryMethod != "explicit" || sources2[0].TournamentID != nil {
			t.Errorf("F005 asset 404 sources = %+v, want only untagged Steam s2", sources2)
		}

		// 3) Counterexamples: tournament shard cannot be "steam", and fallback cannot hold tournament_mock.
		zeroNet := task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			t.Errorf("refused config should not hit network: %s", req.URL.String())
			return nil, errors.New("unexpected network call")
		})
		if _, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: t.TempDir(), RunID: "bad-shard", Shard: "steam", APIKey: task005FakeAPIKey, Routes: routes,
			Collector: collector.Options{Transport: zeroNet},
		}); err == nil {
			t.Errorf("expected error when tournament Shard == steam")
		}
		if _, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: t.TempDir(), RunID: "bad-fallback", Shard: "tournament", APIKey: task005FakeAPIKey, Routes: routes,
			Steam:     []discovery.Record{{Shard: "steam", MatchID: "m1", Source: discovery.SourceTournamentMock}},
			Collector: collector.Options{Transport: zeroNet},
		}); err == nil {
			t.Errorf("expected error when Steam fallback contains tournament_mock source")
		}

		// 4) Unchanged Steam CLI discover path works without key or tournament config.
		tmp := t.TempDir()
		steamData := filepath.Join(tmp, "data")
		samplesFile := writeFixtureFile(t, tmp, "samples.json",
			`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"s1"},{"type":"match","id":"s1"},{"type":"match","id":"s2"}]}}}}`,
		)
		cliSteam := runCollector(t, tmp, task005BrokenProxyEnv(),
			"discover", "--shard", "steam", "--input", samplesFile, "--data-dir", steamData, "--run-id", "steam-unchanged",
		)
		if cliSteam.ExitCode != 0 {
			t.Fatalf("Steam discover CLI regression: exit=%d stderr=%q", cliSteam.ExitCode, cliSteam.Stderr)
		}
		rawSteamSnap, err := os.ReadFile(filepath.Join(steamData, "runs", "steam-unchanged", "ids.jsonl"))
		if err != nil {
			t.Fatalf("read steam snapshot: %v", err)
		}
		gotSteamRecs, err := discovery.ParseSnapshot(rawSteamSnap)
		if err != nil || len(gotSteamRecs) != 2 || gotSteamRecs[0].Shard != "steam" || gotSteamRecs[0].Source != discovery.SourceSamplesFile {
			t.Errorf("Steam snapshot records = %+v (err=%v)", gotSteamRecs, err)
		}
	})
}

// TestTask005AC4_DisabledUnverifiedLiveBehaviorOffline verifies offline AC4:
//   - Live AC4 against real PUBG API is NOT RUN; this test verifies only that
//     unverified live paths remain disabled, make 0 network requests, record a
//     NOT_RUN capability matrix, block CLI collect --snapshot network downloads
//     for missing/corrupt/mixed tournament_mock sources, and do not leak credentials.
func TestTask005AC4_DisabledUnverifiedLiveBehaviorOffline(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 11, 0, 0, 0, time.UTC)
	routes := task005Routes()

	t.Run("api_refuses_nil_and_real_http_transport_and_writes_not_run_matrix", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			transport http.RoundTripper
		}{
			{"nil_transport", nil},
			{"http_transport", &http.Transport{}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := pubg.NewTournamentClient(task005FakeAPIKey, routes, pubg.Options{Transport: tc.transport}); !errors.Is(err, pubg.ErrTournamentLiveDisabled) {
					t.Errorf("NewTournamentClient(%s) err = %v, want ErrTournamentLiveDisabled", tc.name, err)
				}

				dataDir := t.TempDir()
				rep, err := tournament.Run(context.Background(), tournament.Options{
					DataDir:   dataDir,
					RunID:     "disabled-" + tc.name,
					Shard:     "tournament",
					APIKey:    task005FakeAPIKey,
					Routes:    routes,
					Collector: collector.Options{Transport: tc.transport, Clock: task005NewFakeClock(t0)},
				})
				if !errors.Is(err, pubg.ErrTournamentLiveDisabled) {
					t.Fatalf("tournament.Run(%s) err = %v, want ErrTournamentLiveDisabled", tc.name, err)
				}
				if rep.Complete {
					t.Errorf("disabled Run Complete = true, want false")
				}
				m := task005ReadMatrix(t, dataDir, "disabled-"+tc.name)
				task005AssertAll12Steps(t, m, tournament.EvidenceNotRun)
				for _, row := range m.Steps {
					if row.Requests != 0 || row.Reasons[tournament.ReasonLiveDisabled] != 1 || row.Conclusion != tournament.Unknown {
						t.Errorf("disabled step %s = %+v, want requests=0 live_disabled=1 unknown", row.Step, row)
					}
				}
				if _, err := os.Stat(filepath.Join(dataDir, "runs", "disabled-"+tc.name, "ids.jsonl")); !os.IsNotExist(err) {
					t.Errorf("disabled Run must not write ids.jsonl")
				}
				if _, err := os.Stat(storage.SourcesPath(dataDir, "disabled-"+tc.name)); !os.IsNotExist(err) {
					t.Errorf("disabled Run must not write sources.jsonl")
				}
				task005AssertNoSecretsInDir(t, dataDir, []string{task005FakeAPIKey}, nil)
			})
		}

		// Rerun with nil transport is also refused with ErrTournamentLiveDisabled.
		dataDirRerun := t.TempDir()
		_, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir:   dataDirRerun,
			RunID:     "disabled-rerun",
			Shard:     "tournament",
			Collector: collector.Options{Clock: task005NewFakeClock(t0)},
		}, "prior-run")
		if !errors.Is(err, pubg.ErrTournamentLiveDisabled) {
			t.Errorf("Rerun(nil transport) err = %v, want ErrTournamentLiveDisabled", err)
		}
	})

	t.Run("unverified_nil_detail_route_stops_safely_and_keeps_steam_fallback", func(t *testing.T) {
		dataDir := t.TempDir()
		counter := task005NewReqCounter()
		steamTel := "https://cdn.invalid/steam/s-unverified"
		steamMatch := task005MakeMatchJSON("steam", "s1", steamTel)
		steamTelBody := task005MakeTelemetryJSON(14)

		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "unverified-detail",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  pubg.TournamentRoutes{Listing: routes.Listing, Detail: nil},
			Steam: []discovery.Record{
				{Shard: "steam", MatchID: "s1", Source: discovery.SourceSamplesFile, DiscoveredAt: t0},
			},
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1", "t2")), nil
					case "https://api.pubg.com/shards/steam/matches/s1":
						return task005Resp(req, http.StatusOK, steamMatch), nil
					case steamTel:
						return task005Resp(req, http.StatusOK, steamTelBody), nil
					default:
						return nil, fmt.Errorf("unexpected URL with nil Detail route: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("nil Detail route Run failed: %v", err)
		}
		if counter.Total() != 3 || rep.Complete || len(rep.Records) != 0 {
			t.Errorf("nil Detail route requests=%d complete=%v records=%d, want 3, false, 0", counter.Total(), rep.Complete, len(rep.Records))
		}
		if r := rep.Matrix.Row(tournament.StepDetail); r.Requests != 0 || r.Reasons[tournament.ReasonRouteUnverified] != 1 || r.Conclusion != tournament.Unknown {
			t.Errorf("nil Detail route row = %+v, want requests=0 route_unverified=1 unknown", r)
		}
		if rep.Steam.Summary.Complete != 1 {
			t.Errorf("Steam fallback summary = %+v, want 1 complete", rep.Steam.Summary)
		}
		task005AssertManifestValid(t, dataDir, "steam", "s1", steamMatch, steamTelBody)
	})

	t.Run("cli_tournaments_disabled_no_network_no_key_leak_and_validation", func(t *testing.T) {
		tmp := t.TempDir()
		dataDir := filepath.Join(tmp, "data")

		res := runCollector(t, tmp, task005BrokenProxyEnv("PUBG_API_KEY="+task005FakeAPIKey),
			"tournaments", "--data-dir", dataDir, "--run-id", "cli-disabled",
		)
		if res.ExitCode != 1 {
			t.Errorf("collector tournaments exit = %d, want 1; stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
		}
		if !strings.Contains(res.Stdout, "capability matrix") {
			t.Errorf("stdout missing matrix path notice: %q", res.Stdout)
		}
		if strings.Contains(res.Stdout, task005FakeAPIKey) || strings.Contains(res.Stderr, task005FakeAPIKey) {
			t.Errorf("API key leaked in CLI output")
		}
		m := task005ReadMatrix(t, dataDir, "cli-disabled")
		task005AssertAll12Steps(t, m, tournament.EvidenceNotRun)
		for _, row := range m.Steps {
			if row.Requests != 0 || row.Reasons[tournament.ReasonLiveDisabled] != 1 || row.Conclusion != tournament.Unknown {
				t.Errorf("CLI disabled step %s = %+v", row.Step, row)
			}
		}
		task005AssertNoSecretsInDir(t, dataDir, []string{task005FakeAPIKey}, nil)

		// Existing run ID is refused without overwriting prior matrix.
		beforeMatrix, err := os.ReadFile(tournament.MatrixPath(dataDir, "cli-disabled"))
		if err != nil {
			t.Fatalf("read prior matrix: %v", err)
		}
		dupRes := runCollector(t, tmp, task005BrokenProxyEnv(),
			"tournaments", "--data-dir", dataDir, "--run-id", "cli-disabled",
		)
		if dupRes.ExitCode != 1 {
			t.Errorf("duplicate run ID exit = %d, want 1", dupRes.ExitCode)
		}
		afterMatrix, err := os.ReadFile(tournament.MatrixPath(dataDir, "cli-disabled"))
		if err != nil || !bytes.Equal(beforeMatrix, afterMatrix) {
			t.Errorf("duplicate run ID overwrote existing capability.json")
		}

		// Invalid CLI flags return exit 2 and create nothing.
		for _, tc := range []struct {
			name string
			args []string
		}{
			{"missing_run_id", []string{"tournaments", "--data-dir", filepath.Join(tmp, "bad1")}},
			{"unsafe_run_id", []string{"tournaments", "--data-dir", filepath.Join(tmp, "bad2"), "--run-id", "../bad"}},
			{"empty_data_dir", []string{"tournaments", "--data-dir", "", "--run-id", "ok"}},
			{"extra_positional", []string{"tournaments", "--data-dir", filepath.Join(tmp, "bad3"), "--run-id", "ok", "extra"}},
		} {
			badRes := runCollector(t, tmp, task005BrokenProxyEnv(), tc.args...)
			if badRes.ExitCode != 2 {
				t.Errorf("%s exit = %d, want 2; stderr=%q", tc.name, badRes.ExitCode, badRes.Stderr)
			}
		}
	})

	t.Run("counterexample_cli_collect_blocks_missing_corrupt_and_mixed_tournament_mock", func(t *testing.T) {
		seedMockAndSteam := func(t *testing.T) (dataDir string, mockSnap string, steamSnap string) {
			t.Helper()
			dataDir = t.TempDir()
			telMock := "https://cdn.invalid/t/m1-cli"
			telSteam := "https://cdn.invalid/s/s1-cli"
			rep, err := tournament.Run(context.Background(), tournament.Options{
				DataDir: dataDir,
				RunID:   "seed-run",
				Shard:   "tournament",
				APIKey:  task005FakeAPIKey,
				Routes:  routes,
				Steam: []discovery.Record{
					{Shard: "steam", MatchID: "s1", Source: discovery.SourceSamplesFile, DiscoveredAt: t0},
				},
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						switch req.URL.String() {
						case routes.Listing:
							return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
						case routes.Detail("t1"):
							return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
						case "https://api.pubg.com/shards/tournament/matches/m1":
							return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m1", telMock)), nil
						case telMock:
							return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(15)), nil
						case "https://api.pubg.com/shards/steam/matches/s1":
							return task005Resp(req, http.StatusOK, task005MakeMatchJSON("steam", "s1", telSteam)), nil
						case telSteam:
							return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(25)), nil
						default:
							return nil, fmt.Errorf("unexpected seed URL: %s", req.URL.String())
						}
					}),
					Clock:  task005NewFakeClock(t0),
					Jitter: func() time.Duration { return 0 },
				},
			})
			if err != nil || !rep.Complete {
				t.Fatalf("seed mock+steam run failed: err=%v complete=%v", err, rep.Complete)
			}
			return dataDir,
				filepath.Join(dataDir, "runs", "seed-run", "ids.jsonl"),
				filepath.Join(dataDir, "runs", "seed-run"+tournament.SteamSuffix, "ids.jsonl")
		}

		assertBlockedCollect := func(t *testing.T, dataDir, snapPath, runID string) {
			t.Helper()
			env, hits := task005StartProxyTrap(t)
			res := runCollector(t, dataDir, env,
				"collect", "--snapshot", snapPath, "--data-dir", dataDir, "--run-id", runID,
			)
			if res.ExitCode != 1 {
				t.Errorf("collect %s exit = %d, want 1; stdout=%q stderr=%q", runID, res.ExitCode, res.Stdout, res.Stderr)
			}
			if hits() != 0 {
				t.Errorf("collect %s attempted %d outbound proxy request(s), want 0", runID, hits())
			}
			if res.Stdout != "" {
				t.Errorf("blocked collect %s wrote unexpected stdout: %q", runID, res.Stdout)
			}
			if !strings.Contains(res.Stderr, discovery.SourceTournamentMock) || !strings.Contains(res.Stderr, pubg.ErrTournamentLiveDisabled.Error()) {
				t.Errorf("blocked collect %s stderr = %q, want mention of %q and %q",
					runID, res.Stderr, discovery.SourceTournamentMock, pubg.ErrTournamentLiveDisabled.Error())
			}
			if _, err := os.Stat(pubg.ResultsPath(dataDir, runID)); !os.IsNotExist(err) {
				t.Errorf("blocked collect %s must not create results.jsonl", runID)
			}
			if _, err := os.Stat(collector.SummaryPath(dataDir, runID)); !os.IsNotExist(err) {
				t.Errorf("blocked collect %s must not create summary.json", runID)
			}
		}

		// 1) Missing Bronze pair for tournament_mock -> blocked with 0 network attempts.
		t.Run("missing_mock_pair", func(t *testing.T) {
			dataDir := t.TempDir()
			snapPath, err := discovery.WriteSnapshot(dataDir, "snap-missing", []discovery.Record{
				{Shard: "tournament", MatchID: "m-missing", Source: discovery.SourceTournamentMock, DiscoveredAt: t0},
			})
			if err != nil {
				t.Fatalf("write missing snapshot: %v", err)
			}
			assertBlockedCollect(t, dataDir, snapPath, "collect-missing")
		})

		// 2) Corrupt telemetry checksum for tournament_mock -> blocked with 0 network attempts.
		t.Run("corrupt_mock_telemetry", func(t *testing.T) {
			dataDir, mockSnap, _ := seedMockAndSteam(t)
			telPath := filepath.Join(dataDir, "bronze", storage.Telemetry, "tournament", "m1.json")
			if err := os.WriteFile(telPath, task005MakeTelemetryJSON(999), 0o600); err != nil {
				t.Fatalf("corrupt telemetry: %v", err)
			}
			assertBlockedCollect(t, dataDir, mockSnap, "collect-bad-tel")
		})

		// 3) Corrupt match checksum for tournament_mock -> blocked with 0 network attempts.
		t.Run("corrupt_mock_match", func(t *testing.T) {
			dataDir, mockSnap, _ := seedMockAndSteam(t)
			matchPath := filepath.Join(dataDir, "bronze", storage.Matches, "tournament", "m1.json")
			if err := os.WriteFile(matchPath, task005MakeMatchJSON("tournament", "m1", "https://cdn.invalid/t/tampered"), 0o600); err != nil {
				t.Fatalf("corrupt match: %v", err)
			}
			assertBlockedCollect(t, dataDir, mockSnap, "collect-bad-match")
		})

		// 4) Missing manifest for tournament_mock (raw match + telemetry exist) -> blocked with 0 network attempts.
		t.Run("missing_mock_manifest", func(t *testing.T) {
			dataDir, mockSnap, _ := seedMockAndSteam(t)
			if err := os.Remove(filepath.Join(dataDir, "bronze", storage.Manifests, "tournament", "m1.json")); err != nil {
				t.Fatalf("remove manifest: %v", err)
			}
			assertBlockedCollect(t, dataDir, mockSnap, "collect-no-manifest")
		})

		// 5) Mixed snapshot (complete Steam + missing tournament_mock) -> blocked with 0 network attempts.
		t.Run("mixed_snapshot_with_missing_mock_blocked", func(t *testing.T) {
			dataDir, _, _ := seedMockAndSteam(t)
			mixedSnap, err := discovery.WriteSnapshot(dataDir, "snap-mixed-missing", []discovery.Record{
				{Shard: "steam", MatchID: "s1", Source: discovery.SourceSamplesFile, DiscoveredAt: t0},
				{Shard: "tournament", MatchID: "m-missing", Source: discovery.SourceTournamentMock, DiscoveredAt: t0},
			})
			if err != nil {
				t.Fatalf("write mixed snapshot: %v", err)
			}
			assertBlockedCollect(t, dataDir, mixedSnap, "collect-mixed-missing")
		})

		// 6) Valid mixed complete snapshot and pure Steam snapshot still rerun cleanly with 0 GETs.
		t.Run("mixed_complete_and_steam_rerun_zero_get_preserved", func(t *testing.T) {
			dataDir, _, steamSnap := seedMockAndSteam(t)
			mixedOK, err := discovery.WriteSnapshot(dataDir, "snap-mixed-ok", []discovery.Record{
				{Shard: "steam", MatchID: "s1", Source: discovery.SourceSamplesFile, DiscoveredAt: t0},
				{Shard: "tournament", MatchID: "m1", Source: discovery.SourceTournamentMock, DiscoveredAt: t0},
			})
			if err != nil {
				t.Fatalf("write mixed complete snapshot: %v", err)
			}

			env1, hits1 := task005StartProxyTrap(t)
			resMixed := runCollector(t, dataDir, env1,
				"collect", "--snapshot", mixedOK, "--data-dir", dataDir, "--run-id", "collect-mixed-ok",
			)
			if resMixed.ExitCode != 0 || hits1() != 0 {
				t.Fatalf("mixed complete rerun exit=%d hits=%d stderr=%q", resMixed.ExitCode, hits1(), resMixed.Stderr)
			}
			var mixedSum collector.Summary
			rawMixed, err := os.ReadFile(collector.SummaryPath(dataDir, "collect-mixed-ok"))
			if err != nil || json.Unmarshal(rawMixed, &mixedSum) != nil {
				t.Fatalf("read mixed rerun summary: %v", err)
			}
			if mixedSum.UniqueIDs != 2 || mixedSum.Skipped != 2 || mixedSum.Attempted != 0 {
				t.Errorf("mixed complete rerun summary = %+v, want 2 skipped 0 attempted", mixedSum)
			}

			env2, hits2 := task005StartProxyTrap(t)
			resSteam := runCollector(t, dataDir, env2,
				"collect", "--snapshot", steamSnap, "--data-dir", dataDir, "--run-id", "collect-steam-ok",
			)
			if resSteam.ExitCode != 0 || hits2() != 0 {
				t.Fatalf("steam rerun exit=%d hits=%d stderr=%q", resSteam.ExitCode, hits2(), resSteam.Stderr)
			}
			var steamSum collector.Summary
			rawSteam, err := os.ReadFile(collector.SummaryPath(dataDir, "collect-steam-ok"))
			if err != nil || json.Unmarshal(rawSteam, &steamSum) != nil {
				t.Fatalf("read steam rerun summary: %v", err)
			}
			if steamSum.UniqueIDs != 1 || steamSum.Skipped != 1 || steamSum.Attempted != 0 {
				t.Errorf("steam rerun summary = %+v, want 1 skipped 0 attempted", steamSum)
			}
		})
	})
}

// TestTask005AC2_PartialRecoveryPerStepMatrix verifies CR-005-07 & CR-005-10 (AC2 & Q4):
//   - When only telemetry or only match is damaged on disk, collector recovers
//     only the broken part and reuses the intact part.
//   - Each matrix step (match, asset, telemetry) records Requests/Attempted/
//     Succeeded/Reused matching independent HTTP GET counts, and StepSchema
//     counts only freshly validated documents (never counting reused files as
//     fresh attempts).
//   - When a corrupt match reloads with changed content, triggers a fresh
//     telemetry GET, and storage publishing fails deliberately, StepTelemetry
//     records Attempted=1, Succeeded=0, Reused=0, write_failed=1 (never Reused=1).
func TestTask005AC2_PartialRecoveryPerStepMatrix(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	routes := task005Routes()

	seedSingle := func(t *testing.T, dataDir, runID string) (matchBody, telBody []byte, matchURL, telURL string) {
		t.Helper()
		matchURL = "https://api.pubg.com/shards/tournament/matches/m1"
		telURL = "https://cdn.invalid/t/m1-partial-rec"
		matchBody = task005MakeMatchJSON("tournament", "m1", telURL)
		telBody = task005MakeTelemetryJSON(15)
		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   runID,
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case matchURL:
						return task005Resp(req, http.StatusOK, matchBody), nil
					case telURL:
						return task005Resp(req, http.StatusOK, telBody), nil
					default:
						return nil, fmt.Errorf("unexpected seed URL: %s", req.URL.String())
					}
				}),
				Clock:  task005NewFakeClock(t0),
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil || !rep.Complete {
			t.Fatalf("seed single run %s failed: err=%v complete=%v", runID, err, rep.Complete)
		}
		return matchBody, telBody, matchURL, telURL
	}

	t.Run("telemetry_corrupt_match_intact_rerun", func(t *testing.T) {
		dataDir := t.TempDir()
		matchBody, telBody, matchURL, telURL := seedSingle(t, dataDir, "orig-tel")

		telPath := filepath.Join(dataDir, "bronze", storage.Telemetry, "tournament", "m1.json")
		if err := os.WriteFile(telPath, task005MakeTelemetryJSON(999), 0o600); err != nil {
			t.Fatalf("corrupt telemetry: %v", err)
		}

		counter := task005NewReqCounter()
		rep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "rerun-tel-recover",
			Shard:   "tournament",
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					if req.URL.String() == telURL {
						return task005Resp(req, http.StatusOK, telBody), nil
					}
					t.Errorf("unexpected GET during telemetry-only recovery: %s", req.URL.String())
					return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
				}),
				Clock:  task005NewFakeClock(t0.Add(time.Minute)),
				Jitter: func() time.Duration { return 0 },
			},
		}, "orig-tel")
		if err != nil {
			t.Fatalf("telemetry recovery Rerun failed: %v", err)
		}
		if !rep.Complete {
			t.Errorf("telemetry recovery Complete = false, want true")
		}
		if counter.Total() != 1 || counter.Count(matchURL) != 0 || counter.Count(telURL) != 1 {
			t.Errorf("GET counts total=%d match=%d tel=%d, want 1, 0, 1",
				counter.Total(), counter.Count(matchURL), counter.Count(telURL))
		}
		if rep.Tournament.Summary.UniqueIDs != 1 || rep.Tournament.Summary.Complete != 1 || rep.Tournament.Summary.Skipped != 0 {
			t.Errorf("summary = %+v, want unique=1 complete=1 skipped=0", rep.Tournament.Summary)
		}

		m := task005ReadMatrix(t, dataDir, "rerun-tel-recover")
		task005AssertAll12Steps(t, m, tournament.EvidenceMock)
		if r := m.Row(tournament.StepMatch); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepMatch = %+v, want req=0 att=0 suc=0 reused=1 observed", r)
		}
		if r := m.Row(tournament.StepAsset); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepAsset = %+v, want req=0 att=0 suc=0 reused=1 observed", r)
		}
		if r := m.Row(tournament.StepTelemetry); r.Requests != 1 || r.HTTPStatus["200"] != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 || r.Conclusion != tournament.Observed {
			t.Errorf("StepTelemetry = %+v, want req=1 200=1 att=1 suc=1 reused=0 observed", r)
		}
		if r := m.Row(tournament.StepSchema); r.Attempted != 1 || r.Succeeded != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepSchema = %+v, want att=1 suc=1 observed (only freshly fetched telemetry)", r)
		}
		if r := m.Row(tournament.StepMetadata); r.Attempted != 1 || r.Succeeded != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepMetadata = %+v, want att=1 suc=1 observed", r)
		}
		task005AssertManifestValid(t, dataDir, "tournament", "m1", matchBody, telBody)
		sources := task005ReadSources(t, dataDir, "rerun-tel-recover")
		if len(sources) != 1 || sources[0].MatchID != "m1" || sources[0].TournamentID == nil || *sources[0].TournamentID != "t1" {
			t.Errorf("sources = %+v, want m1 linked to t1", sources)
		}
	})

	t.Run("telemetry_corrupt_match_intact_via_fresh_run", func(t *testing.T) {
		dataDir := t.TempDir()
		_, telBody, matchURL, telURL := seedSingle(t, dataDir, "orig-tel-fresh")

		telPath := filepath.Join(dataDir, "bronze", storage.Telemetry, "tournament", "m1.json")
		if err := os.WriteFile(telPath, task005MakeTelemetryJSON(888), 0o600); err != nil {
			t.Fatalf("corrupt telemetry: %v", err)
		}

		counter := task005NewReqCounter()
		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "fresh-tel-recover",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case telURL:
						return task005Resp(req, http.StatusOK, telBody), nil
					default:
						t.Errorf("unexpected GET during fresh Run telemetry recovery: %s", req.URL.String())
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock:  task005NewFakeClock(t0.Add(time.Minute)),
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("fresh telemetry recovery Run failed: %v", err)
		}
		if !rep.Complete {
			t.Errorf("fresh telemetry recovery Complete = false, want true")
		}
		if counter.Total() != 3 || counter.Count(matchURL) != 0 || counter.Count(telURL) != 1 {
			t.Errorf("GET counts total=%d match=%d tel=%d, want 3, 0, 1",
				counter.Total(), counter.Count(matchURL), counter.Count(telURL))
		}
		m := task005ReadMatrix(t, dataDir, "fresh-tel-recover")
		if r := m.Row(tournament.StepMatch); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepMatch = %+v, want req=0 att=0 suc=0 reused=1 observed", r)
		}
		if r := m.Row(tournament.StepAsset); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepAsset = %+v, want req=0 att=0 suc=0 reused=1 observed", r)
		}
		if r := m.Row(tournament.StepTelemetry); r.Requests != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 || r.Conclusion != tournament.Observed {
			t.Errorf("StepTelemetry = %+v, want req=1 att=1 suc=1 reused=0 observed", r)
		}
		// 1 listing + 1 detail + 0 reused match + 1 telemetry = 3 freshly checked docs.
		if r := m.Row(tournament.StepSchema); r.Attempted != 3 || r.Succeeded != 3 || r.Conclusion != tournament.Observed {
			t.Errorf("StepSchema = %+v, want att=3 suc=3 observed", r)
		}
	})

	t.Run("telemetry_corrupt_match_intact_telemetry_404", func(t *testing.T) {
		dataDir := t.TempDir()
		_, _, matchURL, telURL := seedSingle(t, dataDir, "orig-tel-404")

		telPath := filepath.Join(dataDir, "bronze", storage.Telemetry, "tournament", "m1.json")
		if err := os.WriteFile(telPath, task005MakeTelemetryJSON(777), 0o600); err != nil {
			t.Fatalf("corrupt telemetry: %v", err)
		}

		counter := task005NewReqCounter()
		rep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "rerun-tel-404",
			Shard:   "tournament",
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					if req.URL.String() == telURL {
						return task005Resp(req, http.StatusNotFound, []byte("not found")), nil
					}
					t.Errorf("unexpected GET when match is intact: %s", req.URL.String())
					return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
				}),
				Clock:  task005NewFakeClock(t0.Add(time.Minute)),
				Jitter: func() time.Duration { return 0 },
			},
		}, "orig-tel-404")
		if err != nil {
			t.Fatalf("telemetry 404 Rerun failed unexpectedly: %v", err)
		}
		if rep.Complete {
			t.Errorf("telemetry 404 Rerun Complete = true, want false")
		}
		if counter.Total() != 1 || counter.Count(matchURL) != 0 || counter.Count(telURL) != 1 {
			t.Errorf("GET counts total=%d match=%d tel=%d, want 1, 0, 1",
				counter.Total(), counter.Count(matchURL), counter.Count(telURL))
		}
		m := task005ReadMatrix(t, dataDir, "rerun-tel-404")
		if r := m.Row(tournament.StepMatch); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepMatch = %+v, want req=0 att=0 suc=0 reused=1 observed", r)
		}
		if r := m.Row(tournament.StepAsset); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepAsset = %+v, want req=0 att=0 suc=0 reused=1 observed", r)
		}
		if r := m.Row(tournament.StepTelemetry); r.Requests != 1 || r.HTTPStatus["404"] != 1 || r.Attempted != 1 || r.Succeeded != 0 || r.Reused != 0 || r.Reasons["http_404"] != 1 || r.Conclusion != tournament.Unknown {
			t.Errorf("StepTelemetry = %+v, want req=1 404=1 att=1 suc=0 reused=0 unknown", r)
		}
		if r := m.Row(tournament.StepSchema); r.Attempted != 0 || r.Succeeded != 0 || r.Conclusion != tournament.Unknown {
			t.Errorf("StepSchema = %+v, want att=0 suc=0 unknown", r)
		}
		if sources := task005ReadSources(t, dataDir, "rerun-tel-404"); len(sources) != 0 {
			t.Errorf("sources for failed telemetry recovery = %+v, want empty", sources)
		}
	})

	t.Run("match_corrupt_telemetry_intact_same_match_reuses_telemetry", func(t *testing.T) {
		dataDir := t.TempDir()
		matchBody, telBody, matchURL, telURL := seedSingle(t, dataDir, "orig-match-same")

		matchPath := filepath.Join(dataDir, "bronze", storage.Matches, "tournament", "m1.json")
		if err := os.WriteFile(matchPath, []byte(`{"corrupt":true}`), 0o600); err != nil {
			t.Fatalf("corrupt match: %v", err)
		}

		counter := task005NewReqCounter()
		rep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "rerun-match-same",
			Shard:   "tournament",
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					if req.URL.String() == matchURL {
						return task005Resp(req, http.StatusOK, matchBody), nil
					}
					t.Errorf("unexpected GET when intact telemetry matches manifest: %s", req.URL.String())
					return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
				}),
				Clock:  task005NewFakeClock(t0.Add(time.Minute)),
				Jitter: func() time.Duration { return 0 },
			},
		}, "orig-match-same")
		if err != nil {
			t.Fatalf("match recovery Rerun failed: %v", err)
		}
		if !rep.Complete {
			t.Errorf("match recovery Complete = false, want true")
		}
		if counter.Total() != 1 || counter.Count(matchURL) != 1 || counter.Count(telURL) != 0 {
			t.Errorf("GET counts total=%d match=%d tel=%d, want 1, 1, 0",
				counter.Total(), counter.Count(matchURL), counter.Count(telURL))
		}
		if rep.Tournament.Summary.UniqueIDs != 1 || rep.Tournament.Summary.Complete != 1 || rep.Tournament.Summary.Skipped != 0 {
			t.Errorf("summary = %+v, want unique=1 complete=1 skipped=0", rep.Tournament.Summary)
		}

		m := task005ReadMatrix(t, dataDir, "rerun-match-same")
		task005AssertAll12Steps(t, m, tournament.EvidenceMock)
		if r := m.Row(tournament.StepMatch); r.Requests != 1 || r.HTTPStatus["200"] != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 || r.Conclusion != tournament.Observed {
			t.Errorf("StepMatch = %+v, want req=1 200=1 att=1 suc=1 reused=0 observed", r)
		}
		if r := m.Row(tournament.StepAsset); r.Requests != 0 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 || r.Conclusion != tournament.Observed {
			t.Errorf("StepAsset = %+v, want req=0 att=1 suc=1 reused=0 observed", r)
		}
		if r := m.Row(tournament.StepTelemetry); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepTelemetry = %+v, want req=0 att=0 suc=0 reused=1 observed", r)
		}
		if r := m.Row(tournament.StepSchema); r.Attempted != 1 || r.Succeeded != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepSchema = %+v, want att=1 suc=1 observed (only freshly fetched match)", r)
		}
		task005AssertManifestValid(t, dataDir, "tournament", "m1", matchBody, telBody)
	})

	t.Run("match_corrupt_telemetry_intact_changed_match_refetches_telemetry", func(t *testing.T) {
		dataDir := t.TempDir()
		_, _, matchURL, _ := seedSingle(t, dataDir, "orig-match-changed")

		matchPath := filepath.Join(dataDir, "bronze", storage.Matches, "tournament", "m1.json")
		if err := os.WriteFile(matchPath, []byte(`{"corrupt":true}`), 0o600); err != nil {
			t.Fatalf("corrupt match: %v", err)
		}

		telURL2 := "https://cdn.invalid/t/m1-updated"
		matchBody2 := task005MakeMatchJSON("tournament", "m1", telURL2)
		telBody2 := task005MakeTelemetryJSON(77)

		counter := task005NewReqCounter()
		rep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "rerun-match-changed",
			Shard:   "tournament",
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case matchURL:
						return task005Resp(req, http.StatusOK, matchBody2), nil
					case telURL2:
						return task005Resp(req, http.StatusOK, telBody2), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock:  task005NewFakeClock(t0.Add(time.Minute)),
				Jitter: func() time.Duration { return 0 },
			},
		}, "orig-match-changed")
		if err != nil {
			t.Fatalf("changed match recovery Rerun failed: %v", err)
		}
		if !rep.Complete {
			t.Errorf("changed match recovery Complete = false, want true")
		}
		if counter.Total() != 2 || counter.Count(matchURL) != 1 || counter.Count(telURL2) != 1 {
			t.Errorf("GET counts total=%d match=%d tel2=%d, want 2, 1, 1",
				counter.Total(), counter.Count(matchURL), counter.Count(telURL2))
		}
		m := task005ReadMatrix(t, dataDir, "rerun-match-changed")
		if r := m.Row(tournament.StepMatch); r.Requests != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 || r.Conclusion != tournament.Observed {
			t.Errorf("StepMatch = %+v, want req=1 att=1 suc=1 reused=0 observed", r)
		}
		if r := m.Row(tournament.StepAsset); r.Requests != 0 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 || r.Conclusion != tournament.Observed {
			t.Errorf("StepAsset = %+v, want req=0 att=1 suc=1 reused=0 observed", r)
		}
		if r := m.Row(tournament.StepTelemetry); r.Requests != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 || r.Conclusion != tournament.Observed {
			t.Errorf("StepTelemetry = %+v, want req=1 att=1 suc=1 reused=0 observed", r)
		}
		if r := m.Row(tournament.StepSchema); r.Attempted != 2 || r.Succeeded != 2 || r.Conclusion != tournament.Observed {
			t.Errorf("StepSchema = %+v, want att=2 suc=2 observed (both match and telemetry freshly fetched)", r)
		}
		task005AssertManifestValid(t, dataDir, "tournament", "m1", matchBody2, telBody2)
	})

	t.Run("mixed_pair_one_skipped_one_telemetry_recovered", func(t *testing.T) {
		dataDir := t.TempDir()
		task005SeedTwoTournamentRun(t, dataDir, "orig-mix", t0)

		tel1Path := filepath.Join(dataDir, "bronze", storage.Telemetry, "tournament", "m1.json")
		if err := os.WriteFile(tel1Path, task005MakeTelemetryJSON(555), 0o600); err != nil {
			t.Fatalf("corrupt m1 telemetry: %v", err)
		}

		tel1URL := "https://cdn.invalid/t/m1"
		counter := task005NewReqCounter()
		rep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "rerun-mix",
			Shard:   "tournament",
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					if req.URL.String() == tel1URL {
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(10)), nil
					}
					t.Errorf("unexpected GET during mixed recovery: %s", req.URL.String())
					return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
				}),
				Clock:  task005NewFakeClock(t0.Add(time.Minute)),
				Jitter: func() time.Duration { return 0 },
			},
		}, "orig-mix")
		if err != nil {
			t.Fatalf("mixed recovery Rerun failed: %v", err)
		}
		if !rep.Complete {
			t.Errorf("mixed recovery Complete = false, want true")
		}
		if counter.Total() != 1 || counter.Count(tel1URL) != 1 {
			t.Errorf("GET counts total=%d tel1=%d, want 1 and 1", counter.Total(), counter.Count(tel1URL))
		}
		if rep.Tournament.Summary.UniqueIDs != 2 || rep.Tournament.Summary.Complete != 1 || rep.Tournament.Summary.Skipped != 1 {
			t.Errorf("summary = %+v, want unique=2 complete=1 skipped=1", rep.Tournament.Summary)
		}
		m := task005ReadMatrix(t, dataDir, "rerun-mix")
		if r := m.Row(tournament.StepMatch); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 2 || r.Conclusion != tournament.Observed {
			t.Errorf("StepMatch = %+v, want req=0 att=0 suc=0 reused=2 observed", r)
		}
		if r := m.Row(tournament.StepAsset); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 2 || r.Conclusion != tournament.Observed {
			t.Errorf("StepAsset = %+v, want req=0 att=0 suc=0 reused=2 observed", r)
		}
		if r := m.Row(tournament.StepTelemetry); r.Requests != 1 || r.HTTPStatus["200"] != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepTelemetry = %+v, want req=1 att=1 suc=1 reused=1 observed", r)
		}
		if r := m.Row(tournament.StepSchema); r.Attempted != 1 || r.Succeeded != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepSchema = %+v, want att=1 suc=1 observed", r)
		}
	})

	// CR-005-10 closure: match corrupt, old telemetry valid on disk, match reloads
	// with changed content -> telemetry is freshly fetched -> deliberate storage
	// write failure. StepTelemetry MUST NOT count telemetry.Reused=1; it must
	// match the independent GET count (Requests=1, Attempted=1, Succeeded=0,
	// Reused=0, write_failed=1, Conclusion=unknown).
	t.Run("cr005_10_match_corrupt_changed_telemetry_refetched_then_write_fails", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			gzip bool
		}{
			{name: "plain", gzip: false},
			{name: "gzip", gzip: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				origRun := "orig-wf-changed-" + tc.name
				rerunID := "rerun-wf-changed-" + tc.name
				_, _, matchURL, _ := seedSingle(t, dataDir, origRun)

				store := storage.New(dataDir)
				manifestBefore, err := store.Read(storage.Manifests, "tournament", "m1")
				if err != nil {
					t.Fatalf("read manifest before: %v", err)
				}

				// Corrupt match while leaving prior telemetry and manifest intact.
				matchPath := filepath.Join(dataDir, "bronze", storage.Matches, "tournament", "m1.json")
				if err := os.WriteFile(matchPath, []byte(`{"corrupt":true}`), 0o600); err != nil {
					t.Fatalf("corrupt match: %v", err)
				}
				telPath := filepath.Join(dataDir, "bronze", storage.Telemetry, "tournament", "m1.json")

				telURL2 := "https://cdn.invalid/t/m1-wf-changed-" + tc.name
				matchBody2 := task005MakeMatchJSON("tournament", "m1", telURL2)
				telBody2 := task005MakeTelemetryJSON(88)

				counter := task005NewReqCounter()
				rep, err := tournament.Rerun(context.Background(), tournament.Options{
					DataDir: dataDir,
					RunID:   rerunID,
					Shard:   "tournament",
					Collector: collector.Options{
						Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
							counter.Record(req)
							switch req.URL.String() {
							case matchURL:
								return task005Resp(req, http.StatusOK, matchBody2), nil
							case telURL2:
								// Prior telemetry was already verified before the match GET.
								// Replace telemetry target with a directory so Publish fails
								// deterministically when writing the newly fetched telemetry.
								if rmErr := os.Remove(telPath); rmErr != nil {
									t.Errorf("remove telemetry before write-fail injection: %v", rmErr)
								}
								if mkErr := os.Mkdir(telPath, 0o700); mkErr != nil {
									t.Errorf("mkdir telemetry write-fail blocker: %v", mkErr)
								}
								if tc.gzip {
									return task005Resp(req, http.StatusOK, task005Gzip(t, telBody2), "Content-Encoding", "gzip"), nil
								}
								return task005Resp(req, http.StatusOK, telBody2), nil
							default:
								return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
							}
						}),
						Clock:  task005NewFakeClock(t0.Add(time.Minute)),
						Jitter: func() time.Duration { return 0 },
					},
				}, origRun)

				if err == nil {
					t.Fatalf("expected storage write error, got nil")
				}
				if rep.Complete {
					t.Errorf("Complete = true after storage write failure, want false")
				}
				if counter.Total() != 2 || counter.Count(matchURL) != 1 || counter.Count(telURL2) != 1 {
					t.Errorf("independent GET counts total=%d match=%d tel2=%d, want 2, 1, 1",
						counter.Total(), counter.Count(matchURL), counter.Count(telURL2))
				}
				if rep.Tournament.Summary.UniqueIDs != 1 || rep.Tournament.Summary.Failed != 1 ||
					rep.Tournament.Summary.Complete != 0 || rep.Tournament.Summary.Skipped != 0 ||
					rep.Tournament.Summary.FailedByStage[pubg.StageStorage] != 1 {
					t.Errorf("tournament summary = %+v, want unique=1 failed=1 storage=1", rep.Tournament.Summary)
				}
				if len(rep.Tournament.Results) != 1 || rep.Tournament.Results[0].Outcome != pubg.OutcomeFailed ||
					rep.Tournament.Results[0].Stage != pubg.StageStorage || rep.Tournament.Results[0].Reason != pubg.ReasonWriteFailed {
					t.Errorf("tournament results = %+v, want failed/storage/write_failed", rep.Tournament.Results)
				}

				m := task005ReadMatrix(t, dataDir, rerunID)
				task005AssertAll12Steps(t, m, tournament.EvidenceMock)
				if r := m.Row(tournament.StepMatch); r.Requests != 1 || r.HTTPStatus["200"] != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 || r.Conclusion != tournament.Observed {
					t.Errorf("StepMatch = %+v, want req=1 200=1 att=1 suc=1 reused=0 observed", r)
				}
				if r := m.Row(tournament.StepAsset); r.Requests != 0 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 || r.Conclusion != tournament.Observed {
					t.Errorf("StepAsset = %+v, want req=0 att=1 suc=1 reused=0 observed", r)
				}
				if r := m.Row(tournament.StepTelemetry); r.Requests != 1 || r.HTTPStatus["200"] != 1 || r.Attempted != 1 || r.Succeeded != 0 || r.Reused != 0 || r.Reasons[pubg.ReasonWriteFailed] != 1 || r.Conclusion != tournament.Unknown {
					t.Errorf("StepTelemetry = %+v, want req=1 200=1 att=1 suc=0 reused=0 write_failed=1 unknown", r)
				}
				if r := m.Row(tournament.StepSchema); r.Attempted != 1 || r.Succeeded != 1 || r.Conclusion != tournament.Observed {
					t.Errorf("StepSchema = %+v, want att=1 suc=1 observed", r)
				}

				manifestAfter, err := store.Read(storage.Manifests, "tournament", "m1")
				if err != nil || !bytes.Equal(manifestBefore, manifestAfter) {
					t.Errorf("manifest changed despite failed storage write (err=%v)", err)
				}
				if sources := task005ReadSources(t, dataDir, rerunID); len(sources) != 0 {
					t.Errorf("sources for failed storage write = %+v, want empty", sources)
				}
				task005AssertNoTempEntries(t, dataDir, "tournament")
			})
		}
	})

	// CR-005-10 contrast: match corrupt, old telemetry valid on disk, match reloads
	// with UNCHANGED content -> telemetry is genuinely NOT fetched (0 GETs) -> match
	// write fails. Here StepTelemetry MUST still report Reused=1, Requests=0.
	t.Run("cr005_10_match_corrupt_unchanged_telemetry_reused_then_match_write_fails", func(t *testing.T) {
		dataDir := t.TempDir()
		matchBody, _, matchURL, telURL := seedSingle(t, dataDir, "orig-wf-same")

		matchPath := filepath.Join(dataDir, "bronze", storage.Matches, "tournament", "m1.json")
		if err := os.Remove(matchPath); err != nil {
			t.Fatalf("remove match: %v", err)
		}
		if err := os.Mkdir(matchPath, 0o700); err != nil {
			t.Fatalf("mkdir match write-fail blocker: %v", err)
		}

		counter := task005NewReqCounter()
		rep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "rerun-wf-same",
			Shard:   "tournament",
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					if req.URL.String() == matchURL {
						return task005Resp(req, http.StatusOK, matchBody), nil
					}
					t.Errorf("unexpected GET when unchanged match should reuse telemetry: %s", req.URL.String())
					return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
				}),
				Clock:  task005NewFakeClock(t0.Add(time.Minute)),
				Jitter: func() time.Duration { return 0 },
			},
		}, "orig-wf-same")

		if err == nil {
			t.Fatalf("expected storage write error, got nil")
		}
		if rep.Complete {
			t.Errorf("Complete = true after match write failure, want false")
		}
		if counter.Total() != 1 || counter.Count(matchURL) != 1 || counter.Count(telURL) != 0 {
			t.Errorf("independent GET counts total=%d match=%d tel=%d, want 1, 1, 0",
				counter.Total(), counter.Count(matchURL), counter.Count(telURL))
		}
		m := task005ReadMatrix(t, dataDir, "rerun-wf-same")
		task005AssertAll12Steps(t, m, tournament.EvidenceMock)
		if r := m.Row(tournament.StepMatch); r.Requests != 1 || r.HTTPStatus["200"] != 1 || r.Attempted != 1 || r.Succeeded != 0 || r.Reused != 0 || r.Reasons[pubg.ReasonWriteFailed] != 1 || r.Conclusion != tournament.Unknown {
			t.Errorf("StepMatch = %+v, want req=1 200=1 att=1 suc=0 reused=0 write_failed=1 unknown", r)
		}
		if r := m.Row(tournament.StepAsset); r.Requests != 0 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 || r.Conclusion != tournament.Observed {
			t.Errorf("StepAsset = %+v, want req=0 att=1 suc=1 reused=0 observed", r)
		}
		if r := m.Row(tournament.StepTelemetry); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepTelemetry = %+v, want req=0 att=0 suc=0 reused=1 observed", r)
		}
		if r := m.Row(tournament.StepSchema); r.Attempted != 0 || r.Succeeded != 0 || r.Conclusion != tournament.Unknown {
			t.Errorf("StepSchema = %+v, want att=0 suc=0 unknown", r)
		}
		if sources := task005ReadSources(t, dataDir, "rerun-wf-same"); len(sources) != 0 {
			t.Errorf("sources for failed match write = %+v, want empty", sources)
		}
		task005AssertNoTempEntries(t, dataDir, "tournament")
	})

	// CR-005-10 telemetry-only recovery write failure: intact match reused,
	// telemetry freshly fetched then write fails -> match/asset Reused=1,
	// telemetry Reused=0 with write_failed=1.
	t.Run("cr005_10_match_intact_telemetry_corrupt_refetched_then_write_fails", func(t *testing.T) {
		dataDir := t.TempDir()
		_, telBody, matchURL, telURL := seedSingle(t, dataDir, "orig-wf-tel-only")

		telPath := filepath.Join(dataDir, "bronze", storage.Telemetry, "tournament", "m1.json")
		if err := os.Remove(telPath); err != nil {
			t.Fatalf("remove telemetry: %v", err)
		}
		if err := os.Mkdir(telPath, 0o700); err != nil {
			t.Fatalf("mkdir telemetry write-fail blocker: %v", err)
		}

		counter := task005NewReqCounter()
		rep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "rerun-wf-tel-only",
			Shard:   "tournament",
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					if req.URL.String() == telURL {
						return task005Resp(req, http.StatusOK, telBody), nil
					}
					t.Errorf("unexpected GET when intact match should be reused: %s", req.URL.String())
					return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
				}),
				Clock:  task005NewFakeClock(t0.Add(time.Minute)),
				Jitter: func() time.Duration { return 0 },
			},
		}, "orig-wf-tel-only")

		if err == nil {
			t.Fatalf("expected storage write error, got nil")
		}
		if rep.Complete {
			t.Errorf("Complete = true after telemetry write failure, want false")
		}
		if counter.Total() != 1 || counter.Count(matchURL) != 0 || counter.Count(telURL) != 1 {
			t.Errorf("independent GET counts total=%d match=%d tel=%d, want 1, 0, 1",
				counter.Total(), counter.Count(matchURL), counter.Count(telURL))
		}
		m := task005ReadMatrix(t, dataDir, "rerun-wf-tel-only")
		task005AssertAll12Steps(t, m, tournament.EvidenceMock)
		if r := m.Row(tournament.StepMatch); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepMatch = %+v, want req=0 att=0 suc=0 reused=1 observed", r)
		}
		if r := m.Row(tournament.StepAsset); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 || r.Conclusion != tournament.Observed {
			t.Errorf("StepAsset = %+v, want req=0 att=0 suc=0 reused=1 observed", r)
		}
		if r := m.Row(tournament.StepTelemetry); r.Requests != 1 || r.HTTPStatus["200"] != 1 || r.Attempted != 1 || r.Succeeded != 0 || r.Reused != 0 || r.Reasons[pubg.ReasonWriteFailed] != 1 || r.Conclusion != tournament.Unknown {
			t.Errorf("StepTelemetry = %+v, want req=1 200=1 att=1 suc=0 reused=0 write_failed=1 unknown", r)
		}
		if r := m.Row(tournament.StepSchema); r.Attempted != 0 || r.Succeeded != 0 || r.Conclusion != tournament.Unknown {
			t.Errorf("StepSchema = %+v, want att=0 suc=0 unknown", r)
		}
		if sources := task005ReadSources(t, dataDir, "rerun-wf-tel-only"); len(sources) != 0 {
			t.Errorf("sources for failed telemetry write = %+v, want empty", sources)
		}
		task005AssertNoTempEntries(t, dataDir, "tournament")
	})
}

// TestTask005AC3_SteamMultiMethodProvenance verifies CR-005-05 & CR-005-08 (AC3 & data-model.md):
//   - A Steam match discovered via both samples (samples_api/samples_file) and
//     explicit (ids_file) is deduplicated to 1 line in runs/{run_id}-steam/ids.jsonl
//     and collected once into Bronze (single match + telemetry GET, single manifest)
//     while preserving one source row per distinct (M, run_id, discovery_method)
//     key in snapshots/{run_id}/sources.jsonl.
//   - Duplicate records sharing the same discovery_method (samples_api +
//     samples_file) collapse to a single "samples" provenance row.
//   - Behavior holds on full runs, zero-GET reruns, and missing-tournament fallback.
func TestTask005AC3_SteamMultiMethodProvenance(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 13, 0, 0, 0, time.UTC)
	routes := task005Routes()

	assertSteamSingleSnapshot := func(t *testing.T, dataDir, steamRunID, wantMatchID, wantSource string, wantDiscoveredAt time.Time) {
		t.Helper()
		snapPath := filepath.Join(dataDir, "runs", steamRunID, "ids.jsonl")
		rawSnap, err := os.ReadFile(snapPath)
		if err != nil {
			t.Fatalf("read steam snapshot %s: %v", snapPath, err)
		}
		trimmed := strings.TrimRight(string(rawSnap), "\n")
		if trimmed == "" {
			t.Fatalf("steam snapshot %s is empty, want 1 line", snapPath)
		}
		lines := strings.Split(trimmed, "\n")
		if len(lines) != 1 {
			t.Fatalf("steam snapshot %s has %d lines, want 1 distinct M line:\n%s", snapPath, len(lines), string(rawSnap))
		}
		recs, err := discovery.ParseSnapshot(rawSnap)
		if err != nil || len(recs) != 1 {
			t.Fatalf("parse steam snapshot %s: recs=%+v err=%v, want 1 record", snapPath, recs, err)
		}
		if recs[0].Shard != "steam" || recs[0].MatchID != wantMatchID || recs[0].Source != wantSource || !recs[0].DiscoveredAt.Equal(wantDiscoveredAt) {
			t.Errorf("steam snapshot record = %+v, want steam/%s source=%s discovered_at=%v", recs[0], wantMatchID, wantSource, wantDiscoveredAt)
		}
		resPath := pubg.ResultsPath(dataDir, steamRunID)
		rawRes, err := os.ReadFile(resPath)
		if err != nil {
			t.Fatalf("read steam results %s: %v", resPath, err)
		}
		resTrimmed := strings.TrimRight(string(rawRes), "\n")
		if resTrimmed == "" || len(strings.Split(resTrimmed, "\n")) != 1 {
			t.Errorf("steam results %s line count != 1: %q", resPath, string(rawRes))
		}
		for _, kind := range []string{storage.Matches, storage.Telemetry, storage.Manifests} {
			entries, err := os.ReadDir(filepath.Join(dataDir, "bronze", kind, "steam"))
			if err != nil {
				t.Fatalf("readdir bronze/%s/steam: %v", kind, err)
			}
			if len(entries) != 1 || entries[0].Name() != wantMatchID+".json" {
				t.Errorf("bronze/%s/steam entries = %v, want single %s.json", kind, entries, wantMatchID)
			}
		}
	}

	assertSteamTwoMethods := func(t *testing.T, sources []tournament.Source, wantRunID, wantManifestSHA string) {
		t.Helper()
		var steamRows []tournament.Source
		for _, s := range sources {
			if s.Shard == "steam" && s.MatchID == "s-multi" {
				steamRows = append(steamRows, s)
			}
		}
		if len(steamRows) != 2 {
			t.Fatalf("steam provenance rows for s-multi = %d (%+v), want 2 (samples + explicit)", len(steamRows), steamRows)
		}
		methods := map[string]bool{}
		for _, s := range steamRows {
			if s.RunID != wantRunID {
				t.Errorf("steam source run_id = %q, want %q", s.RunID, wantRunID)
			}
			if s.SourceType != "steam" {
				t.Errorf("steam source_type = %q, want steam", s.SourceType)
			}
			if s.TournamentID != nil || s.TournamentPath != nil {
				t.Errorf("steam source must not carry tournament provenance: %+v", s)
			}
			if s.ManifestSHA256 != wantManifestSHA {
				t.Errorf("steam source manifest_sha256 = %q, want %q", s.ManifestSHA256, wantManifestSHA)
			}
			if s.MatchPath != "bronze/matches/steam/s-multi.json" || s.TelemetryPath != "bronze/telemetry/steam/s-multi.json" {
				t.Errorf("steam source bronze paths unexpected: %+v", s)
			}
			if methods[s.DiscoveryMethod] {
				t.Errorf("duplicate discovery_method %q for same (M, run_id)", s.DiscoveryMethod)
			}
			methods[s.DiscoveryMethod] = true
		}
		if !methods["samples"] || !methods["explicit"] {
			t.Errorf("steam discovery methods = %v, want both samples and explicit", methods)
		}
	}

	t.Run("full_run_and_zero_get_rerun_preserve_both_methods_dedup_same_method", func(t *testing.T) {
		dataDir := t.TempDir()
		tTel := "https://cdn.invalid/t/m1-steam-multi"
		sTel := "https://cdn.invalid/steam/s-multi"
		sMatchBody := task005MakeMatchJSON("steam", "s-multi", sTel)
		sTelBody := task005MakeTelemetryJSON(33)

		steamRecs := []discovery.Record{
			{Shard: "steam", MatchID: "s-multi", Source: discovery.SourceSamplesAPI, DiscoveredAt: t0},
			{Shard: "steam", MatchID: "s-multi", Source: discovery.SourceSamplesFile, DiscoveredAt: t0.Add(time.Second)},
			{Shard: "steam", MatchID: "s-multi", Source: discovery.SourceIDsFile, DiscoveredAt: t0.Add(2 * time.Second)},
		}

		counter := task005NewReqCounter()
		rep1, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "steam-multi-1",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Steam:   steamRecs,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case "https://api.pubg.com/shards/tournament/matches/m1":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m1", tTel)), nil
					case tTel:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(10)), nil
					case "https://api.pubg.com/shards/steam/matches/s-multi":
						return task005Resp(req, http.StatusOK, sMatchBody), nil
					case sTel:
						return task005Resp(req, http.StatusOK, sTelBody), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock:  task005NewFakeClock(t0),
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("steam multi-method Run failed: %v", err)
		}
		if !rep1.Complete {
			t.Errorf("Run Complete = false, want true")
		}
		if counter.Count("https://api.pubg.com/shards/steam/matches/s-multi") != 1 || counter.Count(sTel) != 1 || counter.Total() != 6 {
			t.Errorf("GET counts total=%d steamMatch=%d steamTel=%d, want 6, 1, 1",
				counter.Total(), counter.Count("https://api.pubg.com/shards/steam/matches/s-multi"), counter.Count(sTel))
		}
		if rep1.Steam.Summary.UniqueIDs != 1 || rep1.Steam.Summary.Complete != 1 || rep1.Steam.Summary.Failed != 0 {
			t.Errorf("steam summary = %+v, want unique=1 complete=1 failed=0", rep1.Steam.Summary)
		}
		assertSteamSingleSnapshot(t, dataDir, "steam-multi-1"+tournament.SteamSuffix, "s-multi", discovery.SourceSamplesAPI, t0)
		task005AssertManifestValid(t, dataDir, "steam", "s-multi", sMatchBody, sTelBody)
		manifestRaw, err := storage.New(dataDir).Read(storage.Manifests, "steam", "s-multi")
		if err != nil {
			t.Fatalf("read steam manifest: %v", err)
		}
		manifestSHA := task005SHA256Hex(manifestRaw)

		sources1 := task005ReadSources(t, dataDir, "steam-multi-1")
		if len(sources1) != 3 {
			t.Fatalf("sources1 count = %d, want 3 (1 tournament + 2 steam)", len(sources1))
		}
		assertSteamTwoMethods(t, sources1, "steam-multi-1"+tournament.SteamSuffix, manifestSHA)

		// Rerun with 0 GETs must preserve the same 1-line Steam snapshot and 2 Steam provenance rows under the new run ID.
		rerunCounter := task005NewReqCounter()
		rep2, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "steam-multi-2",
			Shard:   "tournament",
			Steam:   steamRecs,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					rerunCounter.Record(req)
					t.Errorf("unexpected GET on rerun: %s", req.URL.String())
					return nil, errors.New("network not allowed on rerun")
				}),
				Clock: task005NewFakeClock(t0.Add(time.Minute)),
			},
		}, "steam-multi-1")
		if err != nil {
			t.Fatalf("steam multi-method Rerun failed: %v", err)
		}
		if rerunCounter.Total() != 0 || !rep2.Complete {
			t.Errorf("rerun requests=%d complete=%v, want 0 and true", rerunCounter.Total(), rep2.Complete)
		}
		if rep2.Steam.Summary.UniqueIDs != 1 || rep2.Steam.Summary.Skipped != 1 || rep2.Steam.Summary.Attempted != 0 {
			t.Errorf("rerun steam summary = %+v, want unique=1 skipped=1 attempted=0", rep2.Steam.Summary)
		}
		assertSteamSingleSnapshot(t, dataDir, "steam-multi-2"+tournament.SteamSuffix, "s-multi", discovery.SourceSamplesAPI, t0)
		sources2 := task005ReadSources(t, dataDir, "steam-multi-2")
		if len(sources2) != 3 {
			t.Fatalf("sources2 count = %d, want 3 (1 tournament + 2 steam)", len(sources2))
		}
		assertSteamTwoMethods(t, sources2, "steam-multi-2"+tournament.SteamSuffix, manifestSHA)
	})

	t.Run("fallback_only_reversed_order_ids_file_before_samples_api", func(t *testing.T) {
		dataDir := t.TempDir()
		sTel := "https://cdn.invalid/steam/s-multi-rev"
		sMatchBody := task005MakeMatchJSON("steam", "s-multi", sTel)
		sTelBody := task005MakeTelemetryJSON(44)

		counter := task005NewReqCounter()
		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "steam-multi-fallback",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Steam: []discovery.Record{
				{Shard: "steam", MatchID: "s-multi", Source: discovery.SourceIDsFile, DiscoveredAt: t0},
				{Shard: "steam", MatchID: "s-multi", Source: discovery.SourceSamplesAPI, DiscoveredAt: t0.Add(time.Second)},
			},
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1")), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusUnauthorized, []byte(`{"errors":[{"title":"Unauthorized"}]}`)), nil
					case "https://api.pubg.com/shards/steam/matches/s-multi":
						return task005Resp(req, http.StatusOK, sMatchBody), nil
					case sTel:
						return task005Resp(req, http.StatusOK, sTelBody), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("fallback reversed-order Run failed: %v", err)
		}
		if rep.Complete {
			t.Errorf("Run Complete = true when detail returned 401, want false")
		}
		if counter.Count("https://api.pubg.com/shards/steam/matches/s-multi") != 1 || counter.Count(sTel) != 1 {
			t.Errorf("Steam GET counts match=%d tel=%d, want 1 and 1",
				counter.Count("https://api.pubg.com/shards/steam/matches/s-multi"), counter.Count(sTel))
		}
		assertSteamSingleSnapshot(t, dataDir, "steam-multi-fallback"+tournament.SteamSuffix, "s-multi", discovery.SourceIDsFile, t0)
		task005AssertManifestValid(t, dataDir, "steam", "s-multi", sMatchBody, sTelBody)
		manifestRaw, err := storage.New(dataDir).Read(storage.Manifests, "steam", "s-multi")
		if err != nil {
			t.Fatalf("read steam manifest: %v", err)
		}
		sources := task005ReadSources(t, dataDir, "steam-multi-fallback")
		if len(sources) != 2 {
			t.Fatalf("fallback sources count = %d, want 2", len(sources))
		}
		assertSteamTwoMethods(t, sources, "steam-multi-fallback"+tournament.SteamSuffix, task005SHA256Hex(manifestRaw))
	})

	// CR-005-08 closure: exact pair samples_api + ids_file for same M produces
	// 1 line in runs/{run_id}-steam/ids.jsonl, 1 Bronze pair/manifest, 2 provenance
	// lines (preserving each original discovered_at), exact GET counts, and 0-GET CLI rerun.
	t.Run("cr005_08_samples_api_and_ids_file_one_snapshot_line_two_provenance_rows", func(t *testing.T) {
		dataDir := t.TempDir()
		tTel := "https://cdn.invalid/t/m1-cr005-08"
		sTel := "https://cdn.invalid/steam/s-multi-cr005-08"
		sMatchBody := task005MakeMatchJSON("steam", "s-multi", sTel)
		sTelBody := task005MakeTelemetryJSON(55)
		t1 := t0.Add(5 * time.Second)

		counter := task005NewReqCounter()
		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "cr005-08-run",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Steam: []discovery.Record{
				{Shard: "steam", MatchID: "s-multi", Source: discovery.SourceSamplesAPI, DiscoveredAt: t0},
				{Shard: "steam", MatchID: "s-multi", Source: discovery.SourceIDsFile, DiscoveredAt: t1},
			},
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case "https://api.pubg.com/shards/tournament/matches/m1":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m1", tTel)), nil
					case tTel:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(10)), nil
					case "https://api.pubg.com/shards/steam/matches/s-multi":
						return task005Resp(req, http.StatusOK, sMatchBody), nil
					case sTel:
						return task005Resp(req, http.StatusOK, sTelBody), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock:  task005NewFakeClock(t0),
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("CR-005-08 Run failed: %v", err)
		}
		if !rep.Complete {
			t.Errorf("CR-005-08 Run Complete = false, want true")
		}
		if counter.Total() != 6 || counter.Count("https://api.pubg.com/shards/steam/matches/s-multi") != 1 || counter.Count(sTel) != 1 {
			t.Errorf("CR-005-08 GET counts total=%d steamMatch=%d steamTel=%d, want 6, 1, 1",
				counter.Total(), counter.Count("https://api.pubg.com/shards/steam/matches/s-multi"), counter.Count(sTel))
		}
		steamRunID := "cr005-08-run" + tournament.SteamSuffix
		assertSteamSingleSnapshot(t, dataDir, steamRunID, "s-multi", discovery.SourceSamplesAPI, t0)
		task005AssertManifestValid(t, dataDir, "steam", "s-multi", sMatchBody, sTelBody)

		manifestRaw, err := storage.New(dataDir).Read(storage.Manifests, "steam", "s-multi")
		if err != nil {
			t.Fatalf("read steam manifest: %v", err)
		}
		sources := task005ReadSources(t, dataDir, "cr005-08-run")
		if len(sources) != 3 {
			t.Fatalf("CR-005-08 sources count = %d, want 3 (1 tournament + 2 steam)", len(sources))
		}
		assertSteamTwoMethods(t, sources, steamRunID, task005SHA256Hex(manifestRaw))
		byMethod := map[string]tournament.Source{}
		for _, s := range sources {
			if s.Shard == "steam" {
				byMethod[s.DiscoveryMethod] = s
			}
		}
		if !byMethod["samples"].DiscoveredAt.Equal(t0) || !byMethod["explicit"].DiscoveredAt.Equal(t1) {
			t.Errorf("provenance discovered_at mismatch: samples=%v explicit=%v, want %v and %v",
				byMethod["samples"].DiscoveredAt, byMethod["explicit"].DiscoveredAt, t0, t1)
		}

		// Deduplicated Steam snapshot reruns via CLI collect with 0 outbound hits.
		steamSnapPath := filepath.Join(dataDir, "runs", steamRunID, "ids.jsonl")
		env, hits := task005StartProxyTrap(t)
		cliRes := runCollector(t, dataDir, env,
			"collect", "--snapshot", steamSnapPath, "--data-dir", dataDir, "--run-id", "cr005-08-cli-rerun",
		)
		if cliRes.ExitCode != 0 || hits() != 0 {
			t.Fatalf("CR-005-08 CLI collect rerun exit=%d hits=%d stderr=%q", cliRes.ExitCode, hits(), cliRes.Stderr)
		}
		var cliSum collector.Summary
		rawSum, err := os.ReadFile(collector.SummaryPath(dataDir, "cr005-08-cli-rerun"))
		if err != nil || json.Unmarshal(rawSum, &cliSum) != nil {
			t.Fatalf("read CR-005-08 CLI summary: %v", err)
		}
		if cliSum.UniqueIDs != 1 || cliSum.Skipped != 1 || cliSum.Attempted != 0 {
			t.Errorf("CR-005-08 CLI summary = %+v, want unique=1 skipped=1 attempted=0", cliSum)
		}
	})
}

// TestTask005AC3_SteamSourceValidationAndMapping verifies CR-005-09 (AC3 & data-model.md:77):
//   - Steam fallback records accept ONLY verified sources: samples_api, samples_file,
//     and ids_file, mapped explicitly to discovery_method "samples" or "explicit".
//   - Unknown, empty, method-name, tournament, wrong-case, or mixed invalid Steam
//     sources are rejected BEFORE sending any HTTP request or writing any file on
//     disk, on both tournament.Run and tournament.Rerun, without quoting untrusted
//     source values in error messages.
func TestTask005AC3_SteamSourceValidationAndMapping(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 13, 30, 0, 0, time.UTC)
	routes := task005Routes()

	invalidCases := []struct {
		name           string
		steam          []discovery.Record
		forbiddenInErr string
	}{
		{
			name:  "unknown_source",
			steam: []discovery.Record{{Shard: "steam", MatchID: "s1", Source: "unknown", DiscoveredAt: t0}},
		},
		{
			name:  "empty_source",
			steam: []discovery.Record{{Shard: "steam", MatchID: "s1", Source: "", DiscoveredAt: t0}},
		},
		{
			name:           "method_name_explicit_rejected",
			steam:          []discovery.Record{{Shard: "steam", MatchID: "s1", Source: "explicit", DiscoveredAt: t0}},
			forbiddenInErr: "explicit",
		},
		{
			name:           "method_name_samples_rejected",
			steam:          []discovery.Record{{Shard: "steam", MatchID: "s1", Source: "samples", DiscoveredAt: t0}},
			forbiddenInErr: "samples",
		},
		{
			name:           "tournament_source_rejected",
			steam:          []discovery.Record{{Shard: "steam", MatchID: "s1", Source: "tournament", DiscoveredAt: t0}},
			forbiddenInErr: "tournament",
		},
		{
			name:           "tournament_mock_source_rejected",
			steam:          []discovery.Record{{Shard: "steam", MatchID: "s1", Source: discovery.SourceTournamentMock, DiscoveredAt: t0}},
			forbiddenInErr: discovery.SourceTournamentMock,
		},
		{
			name:           "wrong_case_samples_api_rejected",
			steam:          []discovery.Record{{Shard: "steam", MatchID: "s1", Source: "SAMPLES_API", DiscoveredAt: t0}},
			forbiddenInErr: "SAMPLES_API",
		},
		{
			name:           "untrusted_arbitrary_source_not_quoted",
			steam:          []discovery.Record{{Shard: "steam", MatchID: "s1", Source: "manual-untrusted-source", DiscoveredAt: t0}},
			forbiddenInErr: "manual-untrusted-source",
		},
		{
			name:           "secret_like_source_never_echoed",
			steam:          []discovery.Record{{Shard: "steam", MatchID: "s1", Source: task005FakeAPIKey, DiscoveredAt: t0}},
			forbiddenInErr: task005FakeAPIKey,
		},
		{
			name: "mixed_valid_and_unknown_same_match",
			steam: []discovery.Record{
				{Shard: "steam", MatchID: "s1", Source: discovery.SourceSamplesAPI, DiscoveredAt: t0},
				{Shard: "steam", MatchID: "s1", Source: "unknown", DiscoveredAt: t0.Add(time.Second)},
			},
		},
		{
			name: "mixed_valid_and_empty_different_match",
			steam: []discovery.Record{
				{Shard: "steam", MatchID: "s1", Source: discovery.SourceIDsFile, DiscoveredAt: t0},
				{Shard: "steam", MatchID: "s2", Source: "", DiscoveredAt: t0.Add(time.Second)},
			},
		},
	}

	t.Run("rejects_unknown_empty_and_unrecognized_steam_sources_before_io_on_run", func(t *testing.T) {
		for _, tc := range invalidCases {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				counter := task005NewReqCounter()

				rep, err := tournament.Run(context.Background(), tournament.Options{
					DataDir: dataDir,
					RunID:   "bad-steam-src",
					Shard:   "tournament",
					APIKey:  task005FakeAPIKey,
					Routes:  routes,
					Steam:   tc.steam,
					Collector: collector.Options{
						Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
							counter.Record(req)
							t.Errorf("rejected Steam source must send 0 HTTP requests, got %s", req.URL.String())
							return nil, errors.New("unexpected network call")
						}),
						Clock: task005NewFakeClock(t0),
					},
				})
				if err == nil {
					t.Fatalf("%s: expected error for invalid Steam source, got nil", tc.name)
				}
				if rep.Complete {
					t.Errorf("%s: Complete = true, want false", tc.name)
				}
				if counter.Total() != 0 {
					t.Errorf("%s: HTTP requests = %d, want 0", tc.name, counter.Total())
				}
				if strings.Contains(err.Error(), task005FakeAPIKey) {
					t.Errorf("%s: error leaked API key", tc.name)
				}
				if tc.forbiddenInErr != "" && strings.Contains(err.Error(), tc.forbiddenInErr) {
					t.Errorf("%s: error quoted untrusted source %q: %v", tc.name, tc.forbiddenInErr, err)
				}
				entries, readErr := os.ReadDir(dataDir)
				if readErr != nil || len(entries) != 0 {
					t.Errorf("%s: rejected Run wrote to dataDir: entries=%v err=%v", tc.name, entries, readErr)
				}
			})
		}
	})

	t.Run("rejects_unknown_and_empty_steam_sources_before_io_on_rerun", func(t *testing.T) {
		dataDir := t.TempDir()
		task005SeedTwoTournamentRun(t, dataDir, "orig-steam-val", t0)

		for _, tc := range invalidCases {
			t.Run(tc.name, func(t *testing.T) {
				runID := "rerun-bad-" + tc.name
				counter := task005NewReqCounter()

				rep, err := tournament.Rerun(context.Background(), tournament.Options{
					DataDir: dataDir,
					RunID:   runID,
					Shard:   "tournament",
					Steam:   tc.steam,
					Collector: collector.Options{
						Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
							counter.Record(req)
							t.Errorf("rejected Rerun must send 0 HTTP requests, got %s", req.URL.String())
							return nil, errors.New("unexpected network call")
						}),
						Clock: task005NewFakeClock(t0.Add(time.Minute)),
					},
				}, "orig-steam-val")
				if err == nil {
					t.Fatalf("%s: expected error on Rerun for invalid Steam source, got nil", tc.name)
				}
				if rep.Complete {
					t.Errorf("%s: Complete = true, want false", tc.name)
				}
				if counter.Total() != 0 {
					t.Errorf("%s: HTTP requests = %d, want 0", tc.name, counter.Total())
				}
				if strings.Contains(err.Error(), task005FakeAPIKey) {
					t.Errorf("%s: error leaked API key", tc.name)
				}
				if tc.forbiddenInErr != "" && strings.Contains(err.Error(), tc.forbiddenInErr) {
					t.Errorf("%s: error quoted untrusted source %q: %v", tc.name, tc.forbiddenInErr, err)
				}
				for _, p := range []string{
					filepath.Join(dataDir, "runs", runID),
					filepath.Join(dataDir, "runs", runID+tournament.SteamSuffix),
					filepath.Join(dataDir, "snapshots", runID),
				} {
					if _, statErr := os.Lstat(p); !os.IsNotExist(statErr) {
						t.Errorf("%s: rejected Rerun created %s (err=%v)", tc.name, p, statErr)
					}
				}
			})
		}
	})

	t.Run("accepts_and_explicitly_maps_all_three_verified_steam_sources", func(t *testing.T) {
		dataDir := t.TempDir()
		tTel := "https://cdn.invalid/t/m1-steam-map"
		sTelAPI := "https://cdn.invalid/steam/s-api"
		sTelFile := "https://cdn.invalid/steam/s-file"
		sTelIDs := "https://cdn.invalid/steam/s-ids"

		counter := task005NewReqCounter()
		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "steam-src-map",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Steam: []discovery.Record{
				{Shard: "steam", MatchID: "s-api", Source: discovery.SourceSamplesAPI, DiscoveredAt: t0},
				{Shard: "steam", MatchID: "s-file", Source: discovery.SourceSamplesFile, DiscoveredAt: t0.Add(time.Second)},
				{Shard: "steam", MatchID: "s-ids", Source: discovery.SourceIDsFile, DiscoveredAt: t0.Add(2 * time.Second)},
			},
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case "https://api.pubg.com/shards/tournament/matches/m1":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m1", tTel)), nil
					case tTel:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(10)), nil
					case "https://api.pubg.com/shards/steam/matches/s-api":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("steam", "s-api", sTelAPI)), nil
					case sTelAPI:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(21)), nil
					case "https://api.pubg.com/shards/steam/matches/s-file":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("steam", "s-file", sTelFile)), nil
					case sTelFile:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(22)), nil
					case "https://api.pubg.com/shards/steam/matches/s-ids":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("steam", "s-ids", sTelIDs)), nil
					case sTelIDs:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(23)), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock:  task005NewFakeClock(t0),
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("verified Steam sources Run failed: %v", err)
		}
		if !rep.Complete {
			t.Errorf("Run Complete = false, want true")
		}
		if counter.Total() != 10 {
			t.Errorf("total HTTP requests = %d, want 10", counter.Total())
		}

		snapRaw, err := os.ReadFile(filepath.Join(dataDir, "runs", "steam-src-map"+tournament.SteamSuffix, "ids.jsonl"))
		if err != nil {
			t.Fatalf("read steam snapshot: %v", err)
		}
		snapRecs, err := discovery.ParseSnapshot(snapRaw)
		if err != nil || len(snapRecs) != 3 {
			t.Fatalf("steam snapshot recs = %+v (err=%v), want 3", snapRecs, err)
		}

		sources := task005ReadSources(t, dataDir, "steam-src-map")
		if len(sources) != 4 {
			t.Fatalf("sources count = %d, want 4 (1 tournament + 3 steam)", len(sources))
		}
		wantMethod := map[string]string{
			"s-api":  "samples",
			"s-file": "samples",
			"s-ids":  "explicit",
		}
		seenSteam := map[string]bool{}
		for _, s := range sources {
			if s.Shard != "steam" {
				continue
			}
			want, ok := wantMethod[s.MatchID]
			if !ok {
				t.Errorf("unexpected steam source match %s", s.MatchID)
				continue
			}
			seenSteam[s.MatchID] = true
			if s.SourceType != "steam" || s.DiscoveryMethod != want || s.TournamentID != nil || s.TournamentPath != nil {
				t.Errorf("steam source %s = %+v, want source_type=steam method=%s nil tournament", s.MatchID, s, want)
			}
		}
		if len(seenSteam) != 3 {
			t.Errorf("seen steam sources = %v, want all 3", seenSteam)
		}
	})
}

// TestTask005AC3_RerunDuplicateSnapshotProvenance verifies CR-005-06 (AC3 & Q5):
//   - Duplicating a valid line in runs/{orig}/ids.jsonl must never inflate
//     distinct match counts or matrix Reused counters, never emit duplicate
//     (M, run_id, discovery_method) provenance rows in sources.jsonl, and never
//     issue HTTP GETs for complete Bronze pairs (whether rejected or normalized
//     to distinct M).
//   - Conflicting duplicate lines for the same match (different discovered_at)
//     must be rejected with 0 HTTP GETs and without emitting sources.jsonl.
func TestTask005AC3_RerunDuplicateSnapshotProvenance(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 14, 0, 0, 0, time.UTC)

	t.Run("duplicate_identical_line_in_snapshot_no_inflated_counts_or_duplicate_sources", func(t *testing.T) {
		dataDir := t.TempDir()
		task005SeedTwoTournamentRun(t, dataDir, "orig-dup", t0)

		snapPath := filepath.Join(dataDir, "runs", "orig-dup", "ids.jsonl")
		rawSnap, err := os.ReadFile(snapPath)
		if err != nil {
			t.Fatalf("read snapshot: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(rawSnap)), "\n")
		if len(lines) != 2 {
			t.Fatalf("seed snapshot lines = %d, want 2", len(lines))
		}
		// Duplicate the first valid line (m1) -> 3 lines in ids.jsonl for 2 distinct matches.
		dupSnap := strings.Join(append(lines, lines[0]), "\n") + "\n"
		if err := os.WriteFile(snapPath, []byte(dupSnap), 0o600); err != nil {
			t.Fatalf("write duplicated snapshot: %v", err)
		}

		counter := task005NewReqCounter()
		rep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "rerun-dup-exact",
			Shard:   "tournament",
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					t.Errorf("zero-GET rerun unexpectedly issued %s %s", req.Method, req.URL.String())
					return nil, errors.New("network not allowed on rerun")
				}),
				Clock: task005NewFakeClock(t0.Add(time.Minute)),
			},
		}, "orig-dup")

		if counter.Total() != 0 {
			t.Errorf("duplicate snapshot rerun HTTP requests = %d, want 0", counter.Total())
		}
		if err != nil {
			// Contract permits rejecting a duplicated snapshot cleanly.
			if rep.Complete {
				t.Errorf("rejected duplicate snapshot reported Complete = true, want false")
			}
			if _, statErr := os.Stat(storage.SourcesPath(dataDir, "rerun-dup-exact")); !os.IsNotExist(statErr) {
				t.Errorf("rejected duplicate snapshot must not write sources.jsonl")
			}
		} else {
			// Contract permits normalizing to distinct M before counting, collecting, and emitting sources.
			if !rep.Complete {
				t.Errorf("normalized duplicate snapshot rerun Complete = false, want true")
			}
			if len(rep.Records) != 2 {
				t.Errorf("len(rep.Records) = %d, want 2 distinct matches", len(rep.Records))
			}
			if rep.Tournament.Summary.UniqueIDs != 2 || rep.Tournament.Summary.Skipped != 2 || rep.Tournament.Summary.Attempted != 0 {
				t.Errorf("summary = %+v, want unique=2 skipped=2 attempted=0", rep.Tournament.Summary)
			}
			m := task005ReadMatrix(t, dataDir, "rerun-dup-exact")
			task005AssertAll12Steps(t, m, tournament.EvidenceMock)
			for _, step := range []string{tournament.StepMatchIDs, tournament.StepMatch, tournament.StepAsset, tournament.StepTelemetry} {
				if r := m.Row(step); r.Reused != 2 || r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Conclusion != tournament.Observed {
					t.Errorf("step %s = %+v, want reused=2 req=0 att=0 suc=0 observed (must not inflate to 3)", step, r)
				}
			}
			sources := task005ReadSources(t, dataDir, "rerun-dup-exact")
			if len(sources) != 2 {
				t.Fatalf("sources count = %d, want 2 distinct provenance rows (no duplicate)", len(sources))
			}
			type provKey struct{ shard, matchID, runID, method string }
			seen := map[provKey]bool{}
			byMatch := map[string]tournament.Source{}
			for _, s := range sources {
				k := provKey{s.Shard, s.MatchID, s.RunID, s.DiscoveryMethod}
				if seen[k] {
					t.Errorf("duplicate provenance key in sources.jsonl: %+v", k)
				}
				seen[k] = true
				byMatch[s.MatchID] = s
			}
			if s := byMatch["m1"]; s.TournamentID == nil || *s.TournamentID != "t1" ||
				s.TournamentPath == nil || *s.TournamentPath != storage.DetailPath("t1", "orig-dup") {
				t.Errorf("m1 provenance = %+v, want t1", s)
			}
			if s := byMatch["m2"]; s.TournamentID == nil || *s.TournamentID != "t2" ||
				s.TournamentPath == nil || *s.TournamentPath != storage.DetailPath("t2", "orig-dup") {
				t.Errorf("m2 provenance = %+v, want t2", s)
			}
		}

		// CLI collect --snapshot with duplicated complete snapshot must also make 0 outbound hits and not inflate UniqueIDs.
		env, hits := task005StartProxyTrap(t)
		cliRes := runCollector(t, dataDir, env,
			"collect", "--snapshot", snapPath, "--data-dir", dataDir, "--run-id", "cli-dup-exact",
		)
		if hits() != 0 {
			t.Errorf("CLI collect on duplicated complete snapshot attempted %d proxy requests, want 0", hits())
		}
		if cliRes.ExitCode == 0 {
			var cliSum collector.Summary
			rawSum, err := os.ReadFile(collector.SummaryPath(dataDir, "cli-dup-exact"))
			if err != nil || json.Unmarshal(rawSum, &cliSum) != nil {
				t.Fatalf("read CLI summary: %v", err)
			}
			if cliSum.UniqueIDs != 2 || cliSum.Skipped != 2 || cliSum.Attempted != 0 {
				t.Errorf("CLI summary = %+v, want unique=2 skipped=2 attempted=0", cliSum)
			}
		}
	})

	t.Run("duplicate_conflicting_timestamp_line_in_snapshot_rejected_zero_get", func(t *testing.T) {
		dataDir := t.TempDir()
		task005SeedTwoTournamentRun(t, dataDir, "orig-dup-conflict", t0)

		snapPath := filepath.Join(dataDir, "runs", "orig-dup-conflict", "ids.jsonl")
		rawSnap, err := os.ReadFile(snapPath)
		if err != nil {
			t.Fatalf("read snapshot: %v", err)
		}
		recs, err := discovery.ParseSnapshot(rawSnap)
		if err != nil || len(recs) != 2 {
			t.Fatalf("parse seed snapshot: recs=%d err=%v", len(recs), err)
		}
		conflicting := recs[0]
		conflicting.DiscoveredAt = conflicting.DiscoveredAt.Add(5 * time.Minute)
		extraLine, err := json.Marshal(conflicting)
		if err != nil {
			t.Fatalf("marshal conflicting record: %v", err)
		}
		combined := append(bytes.TrimRight(rawSnap, "\n"), '\n')
		combined = append(combined, extraLine...)
		combined = append(combined, '\n')
		if err := os.WriteFile(snapPath, combined, 0o600); err != nil {
			t.Fatalf("write conflicting snapshot: %v", err)
		}

		counter := task005NewReqCounter()
		rep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "rerun-dup-conflict",
			Shard:   "tournament",
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					t.Errorf("unexpected GET on conflicting duplicate snapshot: %s", req.URL.String())
					return nil, errors.New("network not allowed")
				}),
				Clock: task005NewFakeClock(t0.Add(time.Minute)),
			},
		}, "orig-dup-conflict")
		if err == nil {
			t.Fatalf("expected error for conflicting duplicate match lines in snapshot, got nil")
		}
		if counter.Total() != 0 || rep.Complete {
			t.Errorf("requests=%d complete=%v, want 0 and false", counter.Total(), rep.Complete)
		}
		if _, statErr := os.Stat(storage.SourcesPath(dataDir, "rerun-dup-conflict")); !os.IsNotExist(statErr) {
			t.Errorf("conflicting duplicate snapshot must not write sources.jsonl")
		}
	})
}
