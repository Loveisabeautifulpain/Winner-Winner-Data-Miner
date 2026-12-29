package acceptance

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/limiter"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/simulator"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

/*
TASK-008 Independent QA Acceptance Suite (DATA01 · Simulator Go)

Expected outcomes derived independently from tasks/TASK-008.md,
docs/architecture/streaming.md, docs/architecture/data-model.md,
docs/testing/fixtures.md (F008), and docs/testing/test-strategy.md:

- AC1: Selects Steam or provenance-verified tournament match (accepting multiple
  valid discoveries for the same tournament with deterministic selection and a
  single emitted E sequence, while isolating conflicting tournament claims and
  verifying every cited detail); preserves zero-based original event_index,
  compact JSON event_id [shard,match_id,event_index], UTC RFC3339 event_time
  with source precision, and raw payload; breaks timestamp ties by ascending
  original index; records rejects with original index and reason for
  missing/invalid timestamps and malformed elements; keeps all 14 envelope fields
  plus snapshot_id and revision headers; never modifies Bronze files.
- AC2: Fake clock validates 1x, 5x, 10x, 30x on an absolute schedule
  start + (event_time - first_event_time) / speed (30s gap => 30s, 6s, 3s, 1s),
  without cumulative drift under sink latency or overruns, and rejects invalid speeds.
- AC3: Two runs produce distinct UUID v4 simulation_id values with identical E
  sequences; fixed seed and fixed clock reproduce byte-for-byte identical output.
- AC4: Reconciles input, expected, sent, rejected, elapsed, throughput (null when
  elapsed is 0), final MatchEnd and StreamComplete control records, truncated flag
  (including when LogMatchEnd is rejected), event_id digest, and status=failed on
  sink errors or cancellation without emitting unacknowledged counts or controls.
- Safety: Refuses writing inside Bronze or into existing directories, including
  when --out-dir traverses a symlink pointing into Bronze followed by "..".
*/

var task008UUIDv4Re = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

var task008RequiredEnvelopeKeys = []string{
	"schema_version",
	"source_type",
	"shard",
	"match_id",
	"tournament_id",
	"event_index",
	"event_id",
	"event_type",
	"payload",
	"event_time",
	"simulation_id",
	"simulation_time",
	"playback_speed",
	"ingestion_time",
}

type task008FakeClock struct {
	mu      sync.Mutex
	now     time.Time
	sleeps  []time.Duration
	onSleep func(ctx context.Context, call int, d time.Duration) error
}

var _ limiter.Clock = (*task008FakeClock)(nil)

func task008NewFakeClock(start time.Time) *task008FakeClock {
	return &task008FakeClock{now: start.UTC()}
}

func (c *task008FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *task008FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func (c *task008FakeClock) Sleeps() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.sleeps...)
}

func (c *task008FakeClock) Sleep(ctx context.Context, d time.Duration) error {
	c.mu.Lock()
	call := len(c.sleeps)
	c.sleeps = append(c.sleeps, d)
	hook := c.onSleep
	c.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, call, d); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if d > 0 {
		c.mu.Lock()
		c.now = c.now.Add(d)
		c.mu.Unlock()
	}
	return nil
}

type task008Recorded struct {
	Record      simulator.Record
	ValueJSON   []byte
	PublishedAt time.Time
}

type task008RecordingSink struct {
	mu        sync.Mutex
	clock     limiter.Clock
	entries   []task008Recorded
	calls     int
	onPublish func(ctx context.Context, call int, r simulator.Record) error
}

var _ simulator.Sink = (*task008RecordingSink)(nil)

func (s *task008RecordingSink) Publish(ctx context.Context, r simulator.Record) error {
	s.mu.Lock()
	call := s.calls
	s.calls++
	hook := s.onPublish
	clk := s.clock
	s.mu.Unlock()

	var at time.Time
	if clk != nil {
		at = clk.Now()
	}
	if hook != nil {
		if err := hook(ctx, call, r); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	val, err := r.Value()
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.entries = append(s.entries, task008Recorded{
		Record:      r,
		ValueJSON:   val,
		PublishedAt: at,
	})
	s.mu.Unlock()
	return nil
}

func (s *task008RecordingSink) Entries() []task008Recorded {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]task008Recorded(nil), s.entries...)
}

func (s *task008RecordingSink) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

type task008RetryingSink struct {
	maxAttempts int
	clock       *task008FakeClock
	retryDelay  time.Duration
	failLeft    map[int]int
	attempts    map[int][]simulator.Record
	nextIdx     int
	downstream  simulator.Sink
}

var _ simulator.Sink = (*task008RetryingSink)(nil)

func (s *task008RetryingSink) Publish(ctx context.Context, r simulator.Record) error {
	idx := s.nextIdx
	s.nextIdx++
	if s.attempts == nil {
		s.attempts = map[int][]simulator.Record{}
	}
	var lastErr error
	for attempt := 1; attempt <= s.maxAttempts; attempt++ {
		s.attempts[idx] = append(s.attempts[idx], r)
		if s.failLeft[idx] > 0 {
			s.failLeft[idx]--
			lastErr = fmt.Errorf("transient sink error on call %d attempt %d", idx, attempt)
			if attempt < s.maxAttempts && s.clock != nil && s.retryDelay > 0 {
				s.clock.Advance(s.retryDelay)
			}
			continue
		}
		return s.downstream.Publish(ctx, r)
	}
	return lastErr
}

type task008BronzeDigests struct {
	Match    storage.Digest
	Tel      storage.Digest
	Manifest storage.Digest
}

type task008SourceEntry struct {
	Shard           string    `json:"shard"`
	MatchID         string    `json:"match_id"`
	RunID           string    `json:"run_id"`
	DiscoveryMethod string    `json:"discovery_method"`
	SourceType      string    `json:"source_type"`
	TournamentID    *string   `json:"tournament_id"`
	DiscoveredAt    time.Time `json:"discovered_at"`
	ManifestSHA256  string    `json:"manifest_sha256"`
	MatchPath       string    `json:"match_path"`
	TelemetryPath   string    `json:"telemetry_path"`
	TournamentPath  *string   `json:"tournament_path"`
}

func task008PublishBronzePair(t *testing.T, dataDir, shard, matchID string, matchRaw, telemetryRaw []byte) task008BronzeDigests {
	t.Helper()
	store := storage.New(dataDir)
	if err := store.Prepare(shard); err != nil {
		t.Fatalf("prepare shard %q: %v", shard, err)
	}
	if matchRaw == nil {
		matchRaw = []byte(fmt.Sprintf(`{"data":{"type":"match","id":%q,"attributes":{"gameMode":"squad-fpp","mapName":"Baltic_Main"}}}`, matchID))
	}
	md := storage.DigestOf(matchRaw)
	td := storage.DigestOf(telemetryRaw)
	manifest := storage.Manifest{
		SchemaVersion:         storage.SchemaVersion,
		Shard:                 shard,
		MatchID:               matchID,
		FetchedAt:             time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
		MatchBytes:            md.Bytes,
		TelemetryBytes:        td.Bytes,
		MatchSHA256:           md.SHA256,
		TelemetrySHA256:       td.SHA256,
		TelemetryVerification: storage.VerifiedByAssetLink,
		Status:                storage.StatusComplete,
	}
	if err := store.Publish(matchRaw, telemetryRaw, manifest); err != nil {
		t.Fatalf("publish bronze pair %s/%s: %v", shard, matchID, err)
	}
	rawManifest, err := store.Read(storage.Manifests, shard, matchID)
	if err != nil {
		t.Fatalf("read published manifest: %v", err)
	}
	return task008BronzeDigests{
		Match:    md,
		Tel:      td,
		Manifest: storage.DigestOf(rawManifest),
	}
}

func task008TournamentDetailJSON(tournamentID string, matchIDs ...string) []byte {
	refs := make([]map[string]string, 0, len(matchIDs))
	for _, id := range matchIDs {
		refs = append(refs, map[string]string{"type": "match", "id": id})
	}
	doc := map[string]any{
		"data": map[string]any{
			"type": "tournament",
			"id":   tournamentID,
			"relationships": map[string]any{
				"matches": map[string]any{
					"data": refs,
				},
			},
		},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return raw
}

func task008TournamentSourceLine(t *testing.T, runID, tournamentID, shard, matchID, manifestSHA256 string, discoveredAt time.Time) []byte {
	t.Helper()
	detailPath := storage.DetailPath(tournamentID, runID)
	tid := tournamentID
	line, err := json.Marshal(task008SourceEntry{
		Shard:           shard,
		MatchID:         matchID,
		RunID:           runID,
		DiscoveryMethod: "tournament",
		SourceType:      simulator.SourceTournament,
		TournamentID:    &tid,
		DiscoveredAt:    discoveredAt,
		ManifestSHA256:  manifestSHA256,
		MatchPath:       path.Join("bronze", "matches", shard, matchID+".json"),
		TelemetryPath:   path.Join("bronze", "telemetry", shard, matchID+".json"),
		TournamentPath:  &detailPath,
	})
	if err != nil {
		t.Fatalf("marshal source entry: %v", err)
	}
	return append(line, '\n')
}

func task008SaveTournamentFixture(t *testing.T, dataDir, snapshotID, runID, tournamentID, shard, matchID string, manifestSHA256 string) {
	t.Helper()
	store := storage.New(dataDir)
	fetchedAt := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
	detailRaw := task008TournamentDetailJSON(tournamentID, matchID)
	if err := store.SaveDetail(tournamentID, runID, "mock", detailRaw, fetchedAt, []storage.MatchKey{{Shard: shard, MatchID: matchID}}); err != nil {
		t.Fatalf("save tournament detail: %v", err)
	}
	line := task008TournamentSourceLine(t, runID, tournamentID, shard, matchID, manifestSHA256, fetchedAt)
	if err := store.SaveSources(snapshotID, line); err != nil {
		t.Fatalf("save sources.jsonl: %v", err)
	}
}

func task008TreeChecksums(t *testing.T, root string) map[string]string {
	t.Helper()
	out := map[string]string{}
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		return out
	}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		if d.IsDir() {
			out["dir:"+filepath.ToSlash(rel)] = "dir"
			return nil
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(raw)
		out["file:"+filepath.ToSlash(rel)] = fmt.Sprintf("%d:%s", len(raw), hex.EncodeToString(sum[:]))
		return nil
	})
	if err != nil {
		t.Fatalf("walk checksums %s: %v", root, err)
	}
	return out
}

func task008AssertTreeUnchanged(t *testing.T, root string, before map[string]string) {
	t.Helper()
	after := task008TreeChecksums(t, root)
	if len(before) != len(after) {
		t.Fatalf("tree %s file count changed: before=%d after=%d", root, len(before), len(after))
	}
	for k, want := range before {
		if got, ok := after[k]; !ok || got != want {
			t.Fatalf("tree %s entry %s mutated: before=%q after=%q (exists=%v)", root, k, want, got, ok)
		}
	}
}

func task008IndependentEventIDDigest(eventIDs []string) string {
	h := sha256.New()
	for _, id := range eventIDs {
		io.WriteString(h, id+"\n")
	}
	return hex.EncodeToString(h.Sum(nil))
}

func task008AssertUUIDv4(t *testing.T, id string) {
	t.Helper()
	if !task008UUIDv4Re.MatchString(id) {
		t.Fatalf("simulation_id %q is not a lowercase RFC 4122 UUID v4", id)
	}
}

func task008AssertEnvelopeJSON(t *testing.T, raw []byte, wantSource string, wantTournamentID *string) simulator.Envelope {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("unmarshal envelope map: %v\nraw=%s", err, string(raw))
	}
	for _, key := range task008RequiredEnvelopeKeys {
		if _, ok := fields[key]; !ok {
			t.Fatalf("envelope missing required field %q in %s", key, string(raw))
		}
	}
	if wantTournamentID == nil {
		if got := strings.TrimSpace(string(fields["tournament_id"])); got != "null" {
			t.Fatalf("tournament_id for %s must be JSON null, got %s", wantSource, got)
		}
	} else {
		var gotTID string
		if err := json.Unmarshal(fields["tournament_id"], &gotTID); err != nil || gotTID != *wantTournamentID {
			t.Fatalf("tournament_id = %s, want %q", string(fields["tournament_id"]), *wantTournamentID)
		}
	}
	var env simulator.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("unmarshal envelope struct: %v", err)
	}
	if env.SchemaVersion != 1 {
		t.Fatalf("schema_version = %d, want 1", env.SchemaVersion)
	}
	if env.SourceType != wantSource {
		t.Fatalf("source_type = %q, want %q", env.SourceType, wantSource)
	}
	task008AssertUUIDv4(t, env.SimulationID)
	for name, ts := range map[string]string{
		"event_time":      env.EventTime,
		"simulation_time": env.SimulationTime,
		"ingestion_time":  env.IngestionTime,
	} {
		if !strings.HasSuffix(ts, "Z") {
			t.Fatalf("%s %q must be UTC with Z suffix", name, ts)
		}
		if _, err := time.Parse(time.RFC3339Nano, ts); err != nil {
			t.Fatalf("%s %q is not valid RFC3339: %v", name, ts, err)
		}
	}
	return env
}

func task008F008Telemetry() []byte {
	// Fixture F008 from docs/testing/fixtures.md:
	// index 0: +30s, index 1: +0s, index 2: +30s, index 3: null
	return []byte(`[
		{"_T":"LogPlayerPosition","_D":"2026-12-01T00:00:30Z","character":{"name":"p1","note":"a<b&c>d"}},
		{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z","mapName":"Baltic_Main"},
		{"_T":"LogMatchEnd","_D":"2026-12-01T00:00:30Z","characters":[]},
		{"_T":"LogPlayerTakeDamage","_D":null,"damage":10}
	]`)
}

func task008BuildSimulator(t *testing.T, outDir string) string {
	t.Helper()
	root := repoRoot
	if root == "" {
		wd, err := os.Getwd()
		if err != nil {
			t.Fatalf("getwd: %v", err)
		}
		root, err = findRepoRoot(wd)
		if err != nil {
			t.Fatalf("findRepoRoot: %v", err)
		}
	}
	goBin := goBinPath
	if goBin == "" {
		goBin = "go"
	}
	bin := filepath.Join(outDir, "simulator")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command(goBin, "build", "-o", bin, "./cmd/simulator")
	cmd.Dir = root
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("go build ./cmd/simulator failed: %v\n%s", err, stderr.String())
	}
	return bin
}

func task008RunSimulatorCLI(t *testing.T, bin, workDir string, extraEnv []string, args ...string) cmdResult {
	t.Helper()
	cmd := exec.Command(bin, args...)
	if workDir != "" {
		cmd.Dir = workDir
	} else if repoRoot != "" {
		cmd.Dir = repoRoot
	}
	offlineEnv := []string{
		"HTTP_PROXY=http://127.0.0.1:1",
		"HTTPS_PROXY=http://127.0.0.1:1",
		"http_proxy=http://127.0.0.1:1",
		"https_proxy=http://127.0.0.1:1",
		"NO_PROXY=",
		"no_proxy=",
	}
	offlineEnv = append(offlineEnv, extraEnv...)
	cmd.Env = scrubbedEnv(offlineEnv...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	exitCode := 0
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			exitCode = exitErr.ExitCode()
		} else {
			t.Fatalf("execute simulator binary: %v", err)
		}
	}
	return cmdResult{
		ExitCode: exitCode,
		Stdout:   stdout.String(),
		Stderr:   stderr.String(),
	}
}

func TestTask008AC1_F008FixtureSteamTimelineAndBronzeImmutability(t *testing.T) {
	dataDir := t.TempDir()
	digests := task008PublishBronzePair(t, dataDir, "steam", "m-f008", nil, task008F008Telemetry())
	bronzeBefore := task008TreeChecksums(t, filepath.Join(dataDir, "bronze"))

	in, err := simulator.LoadBronze(dataDir, simulator.Selection{
		SourceType: simulator.SourceSteam,
		Shard:      "steam",
		MatchID:    "m-f008",
	})
	if err != nil {
		t.Fatalf("LoadBronze steam F008: %v", err)
	}
	manifest := in.Manifest()
	if manifest.SchemaVersion != 1 || manifest.SnapshotID == "" || len(manifest.Matches) != 1 {
		t.Fatalf("unexpected input manifest: %+v", manifest)
	}
	wantRevision := digests.Match.SHA256 + "." + digests.Tel.SHA256
	if manifest.Matches[0].Revision() != wantRevision {
		t.Fatalf("revision = %q, want %q", manifest.Matches[0].Revision(), wantRevision)
	}
	if manifest.Matches[0].TournamentID != nil || manifest.Matches[0].TournamentPath != nil {
		t.Fatalf("steam manifest must have nil tournament fields: %+v", manifest.Matches[0])
	}

	start := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
	clock := task008NewFakeClock(start)
	sink := &task008RecordingSink{clock: clock}

	report, err := simulator.Run(context.Background(), in, sink, simulator.Options{
		Speed: 5,
		Clock: clock,
	})
	if err != nil {
		t.Fatalf("Run F008 at 5x: %v", err)
	}
	task008AssertTreeUnchanged(t, filepath.Join(dataDir, "bronze"), bronzeBefore)

	entries := sink.Entries()
	if len(entries) != 5 {
		t.Fatalf("sink received %d records, want 5 (3 events + 2 controls)", len(entries))
	}

	wantIndices := []int64{1, 0, 2}
	wantTypes := []string{"LogMatchStart", "LogPlayerPosition", "LogMatchEnd"}
	wantEventTimes := []string{
		"2026-12-01T00:00:00Z",
		"2026-12-01T00:00:30Z",
		"2026-12-01T00:00:30Z",
	}
	wantOffsets := []time.Duration{0, 6 * time.Second, 6 * time.Second}
	wantKey := fmt.Sprintf(`[%q,"steam","m-f008"]`, report.SimulationID)

	var wantEventIDs []string
	for i := 0; i < 3; i++ {
		rec := entries[i].Record
		if rec.Envelope == nil || rec.Control != nil {
			t.Fatalf("record %d must be an envelope", i)
		}
		if rec.Key != wantKey {
			t.Fatalf("record %d key = %q, want %q", i, rec.Key, wantKey)
		}
		if rec.Headers.SnapshotID != manifest.SnapshotID || rec.Headers.Revision != wantRevision {
			t.Fatalf("record %d headers = %+v, want snapshot=%q rev=%q", i, rec.Headers, manifest.SnapshotID, wantRevision)
		}
		env := task008AssertEnvelopeJSON(t, entries[i].ValueJSON, simulator.SourceSteam, nil)
		if env.EventIndex != wantIndices[i] {
			t.Fatalf("event %d index = %d, want %d", i, env.EventIndex, wantIndices[i])
		}
		wantID := fmt.Sprintf(`["steam","m-f008",%d]`, wantIndices[i])
		wantEventIDs = append(wantEventIDs, wantID)
		if env.EventID != wantID {
			t.Fatalf("event %d event_id = %q, want %q", i, env.EventID, wantID)
		}
		if env.EventType != wantTypes[i] {
			t.Fatalf("event %d event_type = %q, want %q", i, env.EventType, wantTypes[i])
		}
		if env.EventTime != wantEventTimes[i] {
			t.Fatalf("event %d event_time = %q, want %q", i, env.EventTime, wantEventTimes[i])
		}
		if env.PlaybackSpeed != 5 {
			t.Fatalf("event %d playback_speed = %v, want 5", i, env.PlaybackSpeed)
		}
		wantDue := start.Add(wantOffsets[i])
		gotSimTime, _ := time.Parse(time.RFC3339Nano, env.SimulationTime)
		if !gotSimTime.Equal(wantDue) {
			t.Fatalf("event %d simulation_time = %s, want %s", i, env.SimulationTime, wantDue.Format(time.RFC3339Nano))
		}
		gotIngest, _ := time.Parse(time.RFC3339Nano, env.IngestionTime)
		if !gotIngest.Equal(wantDue) {
			t.Fatalf("event %d ingestion_time = %s, want %s", i, env.IngestionTime, wantDue.Format(time.RFC3339Nano))
		}
	}

	// Verify HTML characters in payload are not rewritten/escaped.
	if !bytes.Contains(entries[1].ValueJSON, []byte(`"a<b&c>d"`)) {
		t.Fatalf("payload HTML characters were modified: %s", string(entries[1].ValueJSON))
	}

	// Verify rejects and report reconciliation for F008.
	wantRejects := []simulator.Reject{{Index: 3, Reason: simulator.RejectMissingTimestamp}}
	if !slices.Equal(report.Rejects, wantRejects) {
		t.Fatalf("rejects = %+v, want %+v", report.Rejects, wantRejects)
	}
	if report.InputCount != 4 || report.ExpectedCount != 3 || report.SentCount != 3 || report.RejectedCount != 1 {
		t.Fatalf("counts mismatch: %+v", report)
	}
	if report.Truncated {
		t.Fatalf("expected truncated=false when LogMatchEnd is present")
	}
	wantDigest := task008IndependentEventIDDigest(wantEventIDs)
	if report.EventIDSHA256 != wantDigest {
		t.Fatalf("event_id_sha256 = %q, want %q", report.EventIDSHA256, wantDigest)
	}
}

func TestTask008AC1_IndependentTimelineTiesPrecisionOffsetsAndRejects(t *testing.T) {
	// Independent counterexample with timezone offsets resolving to equal UTC instants,
	// sub-nanosecond fractional timestamps, and every class of malformed elements.
	telemetry := []byte(`[
		{"_T":"LogTiePlusTwo","_D":"2026-12-01T02:00:30+02:00","seq":"idx0"},
		{"_T":"LogSubNanoHigh","_D":"2026-12-01T00:00:01.0000000009Z","seq":"idx1"},
		{"_T":"LogBadDate","_D":"2026-02-29T00:00:00Z"},
		{"_T":"LogTieMinusFive","_D":"2026-11-30T19:00:30-05:00","seq":"idx3"},
		"not-an-object",
		{"_T":"LogMissingD"},
		{"_T":"LogLowercaseD","_d":"2026-12-01T00:00:00Z"},
		{"_T":"LogEmptyD","_D":""},
		{"_T":"LogNumericD","_D":1764547200},
		{"_D":"2026-12-01T00:00:00Z"},
		{"_T":"   ","_D":"2026-12-01T00:00:00Z"},
		{"_T":"LogSubNanoLow","_D":"2026-12-01T00:00:01.0000000002Z","seq":"idx11"},
		{"_T":"LogTieZeroFrac","_D":"2026-12-01T00:00:30.000Z","seq":"idx12"},
		{"_T":"LogMicro","_D":"2026-12-01T00:00:00.123456Z","seq":"idx13"},
		null,
		{"_T":"LogTieUTC","_D":"2026-12-01T00:00:30Z","seq":"idx15"}
	]`)

	dataDir := t.TempDir()
	task008PublishBronzePair(t, dataDir, "steam", "m-ties", nil, telemetry)
	bronzeBefore := task008TreeChecksums(t, filepath.Join(dataDir, "bronze"))

	in, err := simulator.LoadBronze(dataDir, simulator.Selection{
		SourceType: simulator.SourceSteam,
		Shard:      "steam",
		MatchID:    "m-ties",
	})
	if err != nil {
		t.Fatalf("LoadBronze m-ties: %v", err)
	}
	clock := task008NewFakeClock(time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC))
	sink := &task008RecordingSink{clock: clock}
	report, err := simulator.Run(context.Background(), in, sink, simulator.Options{Speed: 10, Clock: clock})
	if err != nil {
		t.Fatalf("Run m-ties: %v", err)
	}
	task008AssertTreeUnchanged(t, filepath.Join(dataDir, "bronze"), bronzeBefore)

	// Expected order of valid events:
	// 13 (00:00:00.123456Z)
	// 11 (00:00:01.0000000002Z)
	//  1 (00:00:01.0000000009Z)
	//  0 (00:00:30Z from +02:00)
	//  3 (00:00:30Z from -05:00)
	// 12 (00:00:30.000Z)
	// 15 (00:00:30Z)
	wantOrder := []struct {
		index int64
		typ   string
		ts    string
	}{
		{13, "LogMicro", "2026-12-01T00:00:00.123456Z"},
		{11, "LogSubNanoLow", "2026-12-01T00:00:01.0000000002Z"},
		{1, "LogSubNanoHigh", "2026-12-01T00:00:01.0000000009Z"},
		{0, "LogTiePlusTwo", "2026-12-01T00:00:30Z"},
		{3, "LogTieMinusFive", "2026-12-01T00:00:30Z"},
		{12, "LogTieZeroFrac", "2026-12-01T00:00:30.000Z"},
		{15, "LogTieUTC", "2026-12-01T00:00:30Z"},
	}

	entries := sink.Entries()
	if len(entries) != len(wantOrder)+2 {
		t.Fatalf("got %d records, want %d", len(entries), len(wantOrder)+2)
	}
	for i, want := range wantOrder {
		env := task008AssertEnvelopeJSON(t, entries[i].ValueJSON, simulator.SourceSteam, nil)
		if env.EventIndex != want.index || env.EventType != want.typ || env.EventTime != want.ts {
			t.Fatalf("pos %d: got (idx=%d, type=%q, time=%q), want (idx=%d, type=%q, time=%q)",
				i, env.EventIndex, env.EventType, env.EventTime, want.index, want.typ, want.ts)
		}
		wantID := fmt.Sprintf(`["steam","m-ties",%d]`, want.index)
		if env.EventID != wantID {
			t.Fatalf("pos %d: event_id = %q, want %q", i, env.EventID, wantID)
		}
	}

	wantRejects := []simulator.Reject{
		{Index: 2, Reason: simulator.RejectInvalidTimestamp},
		{Index: 4, Reason: simulator.RejectNotObject},
		{Index: 5, Reason: simulator.RejectMissingTimestamp},
		{Index: 6, Reason: simulator.RejectMissingTimestamp},
		{Index: 7, Reason: simulator.RejectInvalidTimestamp},
		{Index: 8, Reason: simulator.RejectInvalidTimestamp},
		{Index: 9, Reason: simulator.RejectMissingType},
		{Index: 10, Reason: simulator.RejectMissingType},
		{Index: 14, Reason: simulator.RejectNotObject},
	}
	if !slices.Equal(report.Rejects, wantRejects) {
		t.Fatalf("rejects = %+v, want %+v", report.Rejects, wantRejects)
	}
	if report.InputCount != 16 || report.ExpectedCount != 7 || report.SentCount != 7 || report.RejectedCount != 9 {
		t.Fatalf("reconciliation mismatch: %+v", report)
	}
}

func TestTask008AC1_TournamentProvenanceSelectionAndCounterexamples(t *testing.T) {
	t.Run("VerifiedTournamentSource", func(t *testing.T) {
		dataDir := t.TempDir()
		digests := task008PublishBronzePair(t, dataDir, "tournament", "m-tour-1", nil, task008F008Telemetry())
		task008SaveTournamentFixture(t, dataDir, "snap-t1", "run-t1", "tourney-eu", "tournament", "m-tour-1", digests.Manifest.SHA256)

		bronzeBefore := task008TreeChecksums(t, filepath.Join(dataDir, "bronze"))
		snapsBefore := task008TreeChecksums(t, filepath.Join(dataDir, "snapshots"))

		in, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType:        simulator.SourceTournament,
			Shard:             "tournament",
			MatchID:           "m-tour-1",
			TournamentID:      "tourney-eu",
			SourcesSnapshotID: "snap-t1",
		})
		if err != nil {
			t.Fatalf("LoadBronze verified tournament: %v", err)
		}
		m := in.Manifest().Matches[0]
		wantTID := "tourney-eu"
		wantDetailPath := storage.DetailPath("tourney-eu", "run-t1")
		if m.SourceType != simulator.SourceTournament || m.TournamentID == nil || *m.TournamentID != wantTID {
			t.Fatalf("unexpected tournament manifest metadata: %+v", m)
		}
		if m.TournamentPath == nil || *m.TournamentPath != wantDetailPath {
			t.Fatalf("tournament_path = %v, want %q", m.TournamentPath, wantDetailPath)
		}

		clock := task008NewFakeClock(time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC))
		sink := &task008RecordingSink{clock: clock}
		report, err := simulator.Run(context.Background(), in, sink, simulator.Options{Speed: 10, Clock: clock})
		if err != nil {
			t.Fatalf("Run verified tournament: %v", err)
		}
		if report.SourceType != simulator.SourceTournament || report.TournamentID == nil || *report.TournamentID != wantTID {
			t.Fatalf("report tournament fields mismatch: %+v", report)
		}
		for i := 0; i < 3; i++ {
			env := task008AssertEnvelopeJSON(t, sink.Entries()[i].ValueJSON, simulator.SourceTournament, &wantTID)
			if env.Shard != "tournament" || env.MatchID != "m-tour-1" {
				t.Fatalf("unexpected envelope shard/match: %+v", env)
			}
		}
		task008AssertTreeUnchanged(t, filepath.Join(dataDir, "bronze"), bronzeBefore)
		task008AssertTreeUnchanged(t, filepath.Join(dataDir, "snapshots"), snapsBefore)
	})

	t.Run("VerifiedMultiDiscoverySameTournamentDeterminism", func(t *testing.T) {
		// CR-008-01 counterexample: same M discovered across two runs (run-a, run-b)
		// for the same tournament with matching manifest checksum and valid details.
		dataDir := t.TempDir()
		digests := task008PublishBronzePair(t, dataDir, "tournament", "m-multi", nil, task008F008Telemetry())
		store := storage.New(dataDir)
		t1 := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
		t2 := time.Date(2026, 12, 1, 2, 0, 0, 0, time.UTC)
		detailRaw := task008TournamentDetailJSON("tourney-eu", "m-multi")
		keys := []storage.MatchKey{{Shard: "tournament", MatchID: "m-multi"}}
		if err := store.SaveDetail("tourney-eu", "run-a", "mock", detailRaw, t1, keys); err != nil {
			t.Fatalf("save run-a detail: %v", err)
		}
		if err := store.SaveDetail("tourney-eu", "run-b", "mock", detailRaw, t2, keys); err != nil {
			t.Fatalf("save run-b detail: %v", err)
		}

		lineA := task008TournamentSourceLine(t, "run-a", "tourney-eu", "tournament", "m-multi", digests.Manifest.SHA256, t1)
		lineB := task008TournamentSourceLine(t, "run-b", "tourney-eu", "tournament", "m-multi", digests.Manifest.SHA256, t2)
		if err := store.SaveSources("snap-multi-ba", append(append([]byte(nil), lineB...), lineA...)); err != nil {
			t.Fatalf("save snap-multi-ba: %v", err)
		}
		if err := store.SaveSources("snap-multi-ab", append(append([]byte(nil), lineA...), lineB...)); err != nil {
			t.Fatalf("save snap-multi-ab: %v", err)
		}

		bronzeBefore := task008TreeChecksums(t, filepath.Join(dataDir, "bronze"))
		snapsBefore := task008TreeChecksums(t, filepath.Join(dataDir, "snapshots"))

		inBA, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType:        simulator.SourceTournament,
			Shard:             "tournament",
			MatchID:           "m-multi",
			TournamentID:      "tourney-eu",
			SourcesSnapshotID: "snap-multi-ba",
		})
		if err != nil {
			t.Fatalf("LoadBronze multi-discovery (run-b then run-a) failed: %v", err)
		}
		inAB, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType:        simulator.SourceTournament,
			Shard:             "tournament",
			MatchID:           "m-multi",
			TournamentID:      "tourney-eu",
			SourcesSnapshotID: "snap-multi-ab",
		})
		if err != nil {
			t.Fatalf("LoadBronze multi-discovery (run-a then run-b) failed: %v", err)
		}

		mBA, mAB := inBA.Manifest().Matches[0], inAB.Manifest().Matches[0]
		wantTID := "tourney-eu"
		if mBA.SourceType != simulator.SourceTournament || mBA.TournamentID == nil || *mBA.TournamentID != wantTID {
			t.Fatalf("unexpected multi-discovery manifest metadata: %+v", mBA)
		}
		if mBA.TournamentPath == nil || mAB.TournamentPath == nil {
			t.Fatalf("expected non-nil tournament_path: ba=%v ab=%v", mBA.TournamentPath, mAB.TournamentPath)
		}
		if *mBA.TournamentPath != *mAB.TournamentPath {
			t.Fatalf("tournament_path selection depended on sources.jsonl line order: %q vs %q", *mBA.TournamentPath, *mAB.TournamentPath)
		}
		if inBA.Manifest().SnapshotID != inAB.Manifest().SnapshotID {
			t.Fatalf("SnapshotID depended on sources.jsonl line order: %q vs %q", inBA.Manifest().SnapshotID, inAB.Manifest().SnapshotID)
		}
		pathA := storage.DetailPath("tourney-eu", "run-a")
		pathB := storage.DetailPath("tourney-eu", "run-b")
		if *mBA.TournamentPath != pathA && *mBA.TournamentPath != pathB {
			t.Fatalf("selected tournament_path %q is neither %q nor %q", *mBA.TournamentPath, pathA, pathB)
		}

		clock := task008NewFakeClock(time.Date(2026, 12, 10, 10, 30, 0, 0, time.UTC))
		sink := &task008RecordingSink{clock: clock}
		report, err := simulator.Run(context.Background(), inBA, sink, simulator.Options{Speed: 10, Clock: clock})
		if err != nil {
			t.Fatalf("Run multi-discovery tournament: %v", err)
		}
		if report.Status != simulator.StatusComplete || report.SourceType != simulator.SourceTournament ||
			report.TournamentID == nil || *report.TournamentID != wantTID {
			t.Fatalf("multi-discovery report header mismatch: %+v", report)
		}
		if report.InputCount != 4 || report.ExpectedCount != 3 || report.SentCount != 3 || report.RejectedCount != 1 {
			t.Fatalf("multi-discovery must emit exactly one E sequence: %+v", report)
		}
		entries := sink.Entries()
		if len(entries) != 5 {
			t.Fatalf("got %d sink records, want 5 (3 events + 2 controls, no duplication)", len(entries))
		}
		wantIndices := []int64{1, 0, 2}
		var wantEventIDs []string
		for i, wantIdx := range wantIndices {
			env := task008AssertEnvelopeJSON(t, entries[i].ValueJSON, simulator.SourceTournament, &wantTID)
			if env.EventIndex != wantIdx || env.Shard != "tournament" || env.MatchID != "m-multi" {
				t.Fatalf("event %d mismatch: %+v", i, env)
			}
			wantEventIDs = append(wantEventIDs, fmt.Sprintf(`["tournament","m-multi",%d]`, wantIdx))
		}
		wantDigest := task008IndependentEventIDDigest(wantEventIDs)
		if report.EventIDSHA256 != wantDigest {
			t.Fatalf("event_id_sha256 = %q, want %q", report.EventIDSHA256, wantDigest)
		}
		task008AssertTreeUnchanged(t, filepath.Join(dataDir, "bronze"), bronzeBefore)
		task008AssertTreeUnchanged(t, filepath.Join(dataDir, "snapshots"), snapsBefore)
	})

	t.Run("RejectsUnprovenConflictingAndCorruptedSources", func(t *testing.T) {
		cases := []struct {
			name  string
			setup func(t *testing.T, dataDir string) simulator.Selection
		}{
			{
				name: "MissingSourcesSnapshot",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					task008PublishBronzePair(t, dataDir, "tournament", "m-no-src", nil, task008F008Telemetry())
					return simulator.Selection{
						SourceType:        simulator.SourceTournament,
						Shard:             "tournament",
						MatchID:           "m-no-src",
						TournamentID:      "tourney-1",
						SourcesSnapshotID: "missing-snap",
					}
				},
			},
			{
				name: "TournamentCannotUseSteamShard",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					task008PublishBronzePair(t, dataDir, "steam", "m-s", nil, task008F008Telemetry())
					return simulator.Selection{
						SourceType:        simulator.SourceTournament,
						Shard:             "steam",
						MatchID:           "m-s",
						TournamentID:      "tourney-1",
						SourcesSnapshotID: "snap-1",
					}
				},
			},
			{
				name: "SteamRejectsTournamentID",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					task008PublishBronzePair(t, dataDir, "steam", "m-s", nil, task008F008Telemetry())
					return simulator.Selection{
						SourceType:   simulator.SourceSteam,
						Shard:        "steam",
						MatchID:      "m-s",
						TournamentID: "tourney-1",
					}
				},
			},
			{
				name: "StaleManifestSHA256InSources",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					task008PublishBronzePair(t, dataDir, "tournament", "m-stale", nil, task008F008Telemetry())
					task008SaveTournamentFixture(t, dataDir, "snap-stale", "run-1", "tourney-1", "tournament", "m-stale", strings.Repeat("0", 64))
					return simulator.Selection{
						SourceType:        simulator.SourceTournament,
						Shard:             "tournament",
						MatchID:           "m-stale",
						TournamentID:      "tourney-1",
						SourcesSnapshotID: "snap-stale",
					}
				},
			},
			{
				name: "ConflictingTournamentInSameRunDetails",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					digests := task008PublishBronzePair(t, dataDir, "tournament", "m-conflict", nil, task008F008Telemetry())
					task008SaveTournamentFixture(t, dataDir, "snap-c", "run-c", "tourney-1", "tournament", "m-conflict", digests.Manifest.SHA256)
					// Another tournament in the same run also claims m-conflict.
					store := storage.New(dataDir)
					otherDetail := task008TournamentDetailJSON("tourney-2", "m-conflict")
					if err := store.SaveDetail("tourney-2", "run-c", "mock", otherDetail, time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC), []storage.MatchKey{{Shard: "tournament", MatchID: "m-conflict"}}); err != nil {
						t.Fatalf("save competing detail: %v", err)
					}
					return simulator.Selection{
						SourceType:        simulator.SourceTournament,
						Shard:             "tournament",
						MatchID:           "m-conflict",
						TournamentID:      "tourney-1",
						SourcesSnapshotID: "snap-c",
					}
				},
			},
			{
				name: "ConflictingTournamentsAcrossRunsInSources",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					digests := task008PublishBronzePair(t, dataDir, "tournament", "m-conflict-src", nil, task008F008Telemetry())
					store := storage.New(dataDir)
					fetchedAt := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
					keys := []storage.MatchKey{{Shard: "tournament", MatchID: "m-conflict-src"}}
					if err := store.SaveDetail("tourney-1", "run-1", "mock", task008TournamentDetailJSON("tourney-1", "m-conflict-src"), fetchedAt, keys); err != nil {
						t.Fatalf("save tourney-1 detail: %v", err)
					}
					if err := store.SaveDetail("tourney-2", "run-2", "mock", task008TournamentDetailJSON("tourney-2", "m-conflict-src"), fetchedAt.Add(time.Hour), keys); err != nil {
						t.Fatalf("save tourney-2 detail: %v", err)
					}
					line1 := task008TournamentSourceLine(t, "run-1", "tourney-1", "tournament", "m-conflict-src", digests.Manifest.SHA256, fetchedAt)
					line2 := task008TournamentSourceLine(t, "run-2", "tourney-2", "tournament", "m-conflict-src", digests.Manifest.SHA256, fetchedAt.Add(time.Hour))
					if err := store.SaveSources("snap-conflict-src", append(append([]byte(nil), line1...), line2...)); err != nil {
						t.Fatalf("save conflicting sources: %v", err)
					}
					return simulator.Selection{
						SourceType:        simulator.SourceTournament,
						Shard:             "tournament",
						MatchID:           "m-conflict-src",
						TournamentID:      "tourney-1",
						SourcesSnapshotID: "snap-conflict-src",
					}
				},
			},
			{
				name: "MultiDiscoveryWithCorruptedSecondRunDetail",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					digests := task008PublishBronzePair(t, dataDir, "tournament", "m-multi-bad", nil, task008F008Telemetry())
					store := storage.New(dataDir)
					fetchedAt := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
					detailRaw := task008TournamentDetailJSON("tourney-1", "m-multi-bad")
					keys := []storage.MatchKey{{Shard: "tournament", MatchID: "m-multi-bad"}}
					if err := store.SaveDetail("tourney-1", "run-a", "mock", detailRaw, fetchedAt, keys); err != nil {
						t.Fatalf("save run-a detail: %v", err)
					}
					if err := store.SaveDetail("tourney-1", "run-b", "mock", detailRaw, fetchedAt.Add(time.Hour), keys); err != nil {
						t.Fatalf("save run-b detail: %v", err)
					}
					detailAbs := filepath.Join(dataDir, filepath.FromSlash(storage.DetailPath("tourney-1", "run-b")))
					if err := os.WriteFile(detailAbs, []byte(`{"tampered":true}`), 0o600); err != nil {
						t.Fatalf("tamper run-b detail: %v", err)
					}
					lineA := task008TournamentSourceLine(t, "run-a", "tourney-1", "tournament", "m-multi-bad", digests.Manifest.SHA256, fetchedAt)
					lineB := task008TournamentSourceLine(t, "run-b", "tourney-1", "tournament", "m-multi-bad", digests.Manifest.SHA256, fetchedAt.Add(time.Hour))
					if err := store.SaveSources("snap-multi-bad", append(append([]byte(nil), lineA...), lineB...)); err != nil {
						t.Fatalf("save sources: %v", err)
					}
					return simulator.Selection{
						SourceType:        simulator.SourceTournament,
						Shard:             "tournament",
						MatchID:           "m-multi-bad",
						TournamentID:      "tourney-1",
						SourcesSnapshotID: "snap-multi-bad",
					}
				},
			},
			{
				name: "MultiDiscoveryWithConflictInSecondRunDetails",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					digests := task008PublishBronzePair(t, dataDir, "tournament", "m-multi-c2", nil, task008F008Telemetry())
					store := storage.New(dataDir)
					fetchedAt := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
					detailRaw := task008TournamentDetailJSON("tourney-1", "m-multi-c2")
					keys := []storage.MatchKey{{Shard: "tournament", MatchID: "m-multi-c2"}}
					if err := store.SaveDetail("tourney-1", "run-a", "mock", detailRaw, fetchedAt, keys); err != nil {
						t.Fatalf("save run-a detail: %v", err)
					}
					if err := store.SaveDetail("tourney-1", "run-b", "mock", detailRaw, fetchedAt.Add(time.Hour), keys); err != nil {
						t.Fatalf("save run-b detail: %v", err)
					}
					// Competing tournament claims the same match in the second run.
					rivalRaw := task008TournamentDetailJSON("tourney-2", "m-multi-c2")
					if err := store.SaveDetail("tourney-2", "run-b", "mock", rivalRaw, fetchedAt.Add(time.Hour), keys); err != nil {
						t.Fatalf("save rival run-b detail: %v", err)
					}
					lineA := task008TournamentSourceLine(t, "run-a", "tourney-1", "tournament", "m-multi-c2", digests.Manifest.SHA256, fetchedAt)
					lineB := task008TournamentSourceLine(t, "run-b", "tourney-1", "tournament", "m-multi-c2", digests.Manifest.SHA256, fetchedAt.Add(time.Hour))
					if err := store.SaveSources("snap-multi-c2", append(append([]byte(nil), lineA...), lineB...)); err != nil {
						t.Fatalf("save sources: %v", err)
					}
					return simulator.Selection{
						SourceType:        simulator.SourceTournament,
						Shard:             "tournament",
						MatchID:           "m-multi-c2",
						TournamentID:      "tourney-1",
						SourcesSnapshotID: "snap-multi-c2",
					}
				},
			},
			{
				name: "CorruptedTournamentDetailChecksum",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					digests := task008PublishBronzePair(t, dataDir, "tournament", "m-bad-detail", nil, task008F008Telemetry())
					task008SaveTournamentFixture(t, dataDir, "snap-bd", "run-bd", "tourney-1", "tournament", "m-bad-detail", digests.Manifest.SHA256)
					detailAbs := filepath.Join(dataDir, filepath.FromSlash(storage.DetailPath("tourney-1", "run-bd")))
					if err := os.WriteFile(detailAbs, []byte(`{"tampered":true}`), 0o600); err != nil {
						t.Fatalf("tamper detail: %v", err)
					}
					return simulator.Selection{
						SourceType:        simulator.SourceTournament,
						Shard:             "tournament",
						MatchID:           "m-bad-detail",
						TournamentID:      "tourney-1",
						SourcesSnapshotID: "snap-bd",
					}
				},
			},
			{
				name: "DetailDocumentOmitsMatchInMatchKeys",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					digests := task008PublishBronzePair(t, dataDir, "tournament", "m-mismatch", nil, task008F008Telemetry())
					store := storage.New(dataDir)
					fetchedAt := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
					// Detail document lists only another match, while sidecar match_keys claims m-mismatch.
					detailRaw := task008TournamentDetailJSON("tourney-1", "m-other")
					if err := store.SaveDetail("tourney-1", "run-mm", "mock", detailRaw, fetchedAt, []storage.MatchKey{{Shard: "tournament", MatchID: "m-mismatch"}}); err != nil {
						t.Fatalf("save mismatched detail: %v", err)
					}
					line := task008TournamentSourceLine(t, "run-mm", "tourney-1", "tournament", "m-mismatch", digests.Manifest.SHA256, fetchedAt)
					if err := store.SaveSources("snap-mm", line); err != nil {
						t.Fatalf("save sources: %v", err)
					}
					return simulator.Selection{
						SourceType:        simulator.SourceTournament,
						Shard:             "tournament",
						MatchID:           "m-mismatch",
						TournamentID:      "tourney-1",
						SourcesSnapshotID: "snap-mm",
					}
				},
			},
			{
				name: "CorruptedBronzeMatchChecksum",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					task008PublishBronzePair(t, dataDir, "steam", "m-bad-match", nil, task008F008Telemetry())
					p := storage.New(dataDir).Path(storage.Matches, "steam", "m-bad-match")
					if err := os.WriteFile(p, []byte(`{"corrupt":true}`), 0o600); err != nil {
						t.Fatalf("tamper match: %v", err)
					}
					return simulator.Selection{SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-bad-match"}
				},
			},
			{
				name: "CorruptedBronzeTelemetryChecksum",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					task008PublishBronzePair(t, dataDir, "steam", "m-bad-tel", nil, task008F008Telemetry())
					p := storage.New(dataDir).Path(storage.Telemetry, "steam", "m-bad-tel")
					if err := os.WriteFile(p, []byte(`[{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"}]`), 0o600); err != nil {
						t.Fatalf("tamper telemetry: %v", err)
					}
					return simulator.Selection{SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-bad-tel"}
				},
			},
			{
				name: "PathTraversalMatchID",
				setup: func(t *testing.T, dataDir string) simulator.Selection {
					return simulator.Selection{SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "../escape"}
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				sel := tc.setup(t, dataDir)
				if _, err := simulator.LoadBronze(dataDir, sel); err == nil {
					t.Fatalf("LoadBronze(%s) succeeded unexpectedly", tc.name)
				}
			})
		}
	})
}

func TestTask008AC2_FakeClockSpeedsAbsoluteScheduleAndNoCumulativeDrift(t *testing.T) {
	t.Run("Speeds1x5x10x30xOn30sGap", func(t *testing.T) {
		telemetry := []byte(`[
			{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"},
			{"_T":"LogMatchEnd","_D":"2026-12-01T00:00:30Z"}
		]`)
		dataDir := t.TempDir()
		task008PublishBronzePair(t, dataDir, "steam", "m-gap30", nil, telemetry)
		in, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType: simulator.SourceSteam,
			Shard:      "steam",
			MatchID:    "m-gap30",
		})
		if err != nil {
			t.Fatalf("LoadBronze: %v", err)
		}

		cases := []struct {
			speed    float64
			wantWait time.Duration
		}{
			{1, 30 * time.Second},
			{5, 6 * time.Second},
			{10, 3 * time.Second},
			{30, 1 * time.Second},
		}
		start := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%gx", tc.speed), func(t *testing.T) {
				clock := task008NewFakeClock(start)
				sink := &task008RecordingSink{clock: clock}
				report, err := simulator.Run(context.Background(), in, sink, simulator.Options{
					Speed: tc.speed,
					Clock: clock,
				})
				if err != nil {
					t.Fatalf("Run at %gx: %v", tc.speed, err)
				}
				wantSleeps := []time.Duration{0, tc.wantWait}
				if !slices.Equal(clock.Sleeps(), wantSleeps) {
					t.Fatalf("sleeps at %gx = %v, want %v", tc.speed, clock.Sleeps(), wantSleeps)
				}
				if gotElapsed := clock.Now().Sub(start); gotElapsed != tc.wantWait {
					t.Fatalf("fake clock elapsed = %v, want %v", gotElapsed, tc.wantWait)
				}
				if math.Abs(report.ElapsedSeconds-tc.wantWait.Seconds()) > 1e-9 {
					t.Fatalf("report.ElapsedSeconds = %v, want %v", report.ElapsedSeconds, tc.wantWait.Seconds())
				}
				wantRate := 2.0 / tc.wantWait.Seconds()
				if report.EventsPerSec == nil || math.Abs(*report.EventsPerSec-wantRate) > 1e-9 {
					t.Fatalf("report.EventsPerSec = %v, want %v", report.EventsPerSec, wantRate)
				}
				entries := sink.Entries()
				sim0, _ := time.Parse(time.RFC3339Nano, entries[0].Record.Envelope.SimulationTime)
				sim1, _ := time.Parse(time.RFC3339Nano, entries[1].Record.Envelope.SimulationTime)
				if sim1.Sub(sim0) != tc.wantWait {
					t.Fatalf("simulation_time gap = %v, want %v", sim1.Sub(sim0), tc.wantWait)
				}
			})
		}
	})

	t.Run("AbsoluteSchedulePreventsCumulativeDriftUnderSinkLatency", func(t *testing.T) {
		telemetry := []byte(`[
			{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"},
			{"_T":"LogPlayerPosition","_D":"2026-12-01T00:00:10Z"},
			{"_T":"LogPlayerPosition","_D":"2026-12-01T00:00:20Z"},
			{"_T":"LogMatchEnd","_D":"2026-12-01T00:00:30Z"}
		]`)
		dataDir := t.TempDir()
		task008PublishBronzePair(t, dataDir, "steam", "m-drift", nil, telemetry)
		in, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-drift",
		})
		if err != nil {
			t.Fatalf("LoadBronze: %v", err)
		}

		start := time.Date(2026, 12, 10, 13, 0, 0, 0, time.UTC)
		clock := task008NewFakeClock(start)
		sink := &task008RecordingSink{
			clock: clock,
			onPublish: func(_ context.Context, _ int, r simulator.Record) error {
				if r.Envelope != nil {
					clock.Advance(250 * time.Millisecond)
				}
				return nil
			},
		}

		report, err := simulator.Run(context.Background(), in, sink, simulator.Options{Speed: 10, Clock: clock})
		if err != nil {
			t.Fatalf("Run drift check: %v", err)
		}
		wantSleeps := []time.Duration{
			0,
			750 * time.Millisecond,
			750 * time.Millisecond,
			750 * time.Millisecond,
		}
		if !slices.Equal(clock.Sleeps(), wantSleeps) {
			t.Fatalf("sleeps = %v, want %v (cumulative drift detected)", clock.Sleeps(), wantSleeps)
		}
		entries := sink.Entries()
		for i := 0; i < 4; i++ {
			wantDue := start.Add(time.Duration(i) * time.Second)
			if !entries[i].PublishedAt.Equal(wantDue) {
				t.Fatalf("event %d published at %s, want exact absolute %s", i, entries[i].PublishedAt, wantDue)
			}
			gotSim, _ := time.Parse(time.RFC3339Nano, entries[i].Record.Envelope.SimulationTime)
			if !gotSim.Equal(wantDue) {
				t.Fatalf("event %d simulation_time = %s, want %s", i, gotSim, wantDue)
			}
		}
		// 3s to last event + 250ms sink latency on final event = 3.25s total.
		if math.Abs(report.ElapsedSeconds-3.25) > 1e-9 {
			t.Fatalf("report.ElapsedSeconds = %v, want 3.25", report.ElapsedSeconds)
		}
	})

	t.Run("OverrunCatchesUpWithoutNegativeAdvance", func(t *testing.T) {
		telemetry := []byte(`[
			{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"},
			{"_T":"LogPlayerPosition","_D":"2026-12-01T00:00:10Z"},
			{"_T":"LogMatchEnd","_D":"2026-12-01T00:00:20Z"}
		]`)
		dataDir := t.TempDir()
		task008PublishBronzePair(t, dataDir, "steam", "m-overrun", nil, telemetry)
		in, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-overrun",
		})
		if err != nil {
			t.Fatalf("LoadBronze: %v", err)
		}

		start := time.Date(2026, 12, 10, 14, 0, 0, 0, time.UTC)
		clock := task008NewFakeClock(start)
		sink := &task008RecordingSink{
			clock: clock,
			onPublish: func(_ context.Context, call int, _ simulator.Record) error {
				if call == 0 {
					// Overrun event 1's due time (+1.0s) by 400ms.
					clock.Advance(1400 * time.Millisecond)
				}
				return nil
			},
		}
		report, err := simulator.Run(context.Background(), in, sink, simulator.Options{Speed: 10, Clock: clock})
		if err != nil {
			t.Fatalf("Run overrun: %v", err)
		}
		entries := sink.Entries()
		// Event 1: scheduled for +1.0s, actually handed off at +1.4s.
		sim1, _ := time.Parse(time.RFC3339Nano, entries[1].Record.Envelope.SimulationTime)
		ing1, _ := time.Parse(time.RFC3339Nano, entries[1].Record.Envelope.IngestionTime)
		if !sim1.Equal(start.Add(time.Second)) {
			t.Fatalf("event 1 simulation_time = %s, want %s", sim1, start.Add(time.Second))
		}
		if !ing1.Equal(start.Add(1400 * time.Millisecond)) {
			t.Fatalf("event 1 ingestion_time = %s, want %s", ing1, start.Add(1400*time.Millisecond))
		}
		// Event 2: sleeps 600ms and lands exactly back on +2.0s.
		sim2, _ := time.Parse(time.RFC3339Nano, entries[2].Record.Envelope.SimulationTime)
		ing2, _ := time.Parse(time.RFC3339Nano, entries[2].Record.Envelope.IngestionTime)
		if !sim2.Equal(start.Add(2*time.Second)) || !ing2.Equal(start.Add(2*time.Second)) {
			t.Fatalf("event 2 sim=%s ing=%s, want both %s", sim2, ing2, start.Add(2*time.Second))
		}
		if math.Abs(report.ElapsedSeconds-2.0) > 1e-9 {
			t.Fatalf("report.ElapsedSeconds = %v, want 2.0", report.ElapsedSeconds)
		}
	})

	t.Run("InvalidSpeedsRejected", func(t *testing.T) {
		dataDir := t.TempDir()
		task008PublishBronzePair(t, dataDir, "steam", "m-bad-spd", nil, task008F008Telemetry())
		in, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-bad-spd",
		})
		if err != nil {
			t.Fatalf("LoadBronze: %v", err)
		}
		for _, spd := range []float64{0, -1, -0.001, math.NaN(), math.Inf(1), math.Inf(-1)} {
			sink := &task008RecordingSink{}
			rep, err := simulator.Run(context.Background(), in, sink, simulator.Options{Speed: spd})
			if err == nil {
				t.Fatalf("Run with invalid speed %v succeeded", spd)
			}
			if rep.Status != "" || sink.Calls() != 0 {
				t.Fatalf("invalid speed %v must return zero report and 0 sink calls, got status=%q calls=%d", spd, rep.Status, sink.Calls())
			}
		}
	})
}

func TestTask008AC3_UniqueSessionIDsSameEventSequenceAndSeededReproducibility(t *testing.T) {
	dataDir := t.TempDir()
	task008PublishBronzePair(t, dataDir, "steam", "m-ac3", nil, task008F008Telemetry())
	sel := simulator.Selection{SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-ac3"}

	in1, err := simulator.LoadBronze(dataDir, sel)
	if err != nil {
		t.Fatalf("LoadBronze 1: %v", err)
	}
	in2, err := simulator.LoadBronze(dataDir, sel)
	if err != nil {
		t.Fatalf("LoadBronze 2: %v", err)
	}
	if in1.Manifest().SnapshotID != in2.Manifest().SnapshotID {
		t.Fatalf("identical Bronze files must produce identical SnapshotID: %q vs %q", in1.Manifest().SnapshotID, in2.Manifest().SnapshotID)
	}

	t.Run("TwoDefaultRunsHaveDifferentSimulationIDAndIdenticalESequence", func(t *testing.T) {
		start := time.Date(2026, 12, 10, 15, 0, 0, 0, time.UTC)
		sinkA := &task008RecordingSink{clock: task008NewFakeClock(start)}
		repA, err := simulator.Run(context.Background(), in1, sinkA, simulator.Options{Speed: 10, Clock: sinkA.clock})
		if err != nil {
			t.Fatalf("Run A: %v", err)
		}
		sinkB := &task008RecordingSink{clock: task008NewFakeClock(start)}
		repB, err := simulator.Run(context.Background(), in1, sinkB, simulator.Options{Speed: 10, Clock: sinkB.clock})
		if err != nil {
			t.Fatalf("Run B: %v", err)
		}

		task008AssertUUIDv4(t, repA.SimulationID)
		task008AssertUUIDv4(t, repB.SimulationID)
		if repA.SimulationID == repB.SimulationID {
			t.Fatalf("two default runs reused simulation_id %q", repA.SimulationID)
		}
		if repA.EventIDSHA256 != repB.EventIDSHA256 {
			t.Fatalf("event_id_sha256 diverged: %q vs %q", repA.EventIDSHA256, repB.EventIDSHA256)
		}
		eA, eB := sinkA.Entries(), sinkB.Entries()
		if len(eA) != len(eB) || len(eA) != 5 {
			t.Fatalf("record counts A=%d B=%d, want 5", len(eA), len(eB))
		}
		for i := 0; i < 3; i++ {
			if eA[i].Record.Key == eB[i].Record.Key {
				t.Fatalf("record %d keys should differ by simulation_id: %q", i, eA[i].Record.Key)
			}
			a, b := eA[i].Record.Envelope, eB[i].Record.Envelope
			if a.EventID != b.EventID || a.EventIndex != b.EventIndex || a.EventTime != b.EventTime || a.EventType != b.EventType || !bytes.Equal(a.Payload, b.Payload) {
				t.Fatalf("record %d E/payload diverged between runs: %+v vs %+v", i, a, b)
			}
			if eA[i].Record.Headers != eB[i].Record.Headers {
				t.Fatalf("record %d headers diverged: %+v vs %+v", i, eA[i].Record.Headers, eB[i].Record.Headers)
			}
		}
	})

	t.Run("FixedSeedAndFixedClockReproduceByteForByte", func(t *testing.T) {
		runSeeded := func(seed int64) ([]byte, []byte, simulator.Report) {
			var buf bytes.Buffer
			clk := task008NewFakeClock(time.Date(2026, 12, 10, 16, 0, 0, 0, time.UTC))
			rep, err := simulator.Run(context.Background(), in1, simulator.NewJSONLSink(&buf), simulator.Options{
				Speed:  5,
				Clock:  clk,
				Random: rand.New(rand.NewSource(seed)),
			})
			if err != nil {
				t.Fatalf("seeded Run(%d): %v", seed, err)
			}
			repJSON, err := json.Marshal(rep)
			if err != nil {
				t.Fatalf("marshal report: %v", err)
			}
			return buf.Bytes(), repJSON, rep
		}

		stream1, repJSON1, rep1 := runSeeded(20261208)
		stream2, repJSON2, rep2 := runSeeded(20261208)
		if !bytes.Equal(stream1, stream2) {
			t.Fatalf("same seed + fixed clock produced non-identical JSONL stream")
		}
		if !bytes.Equal(repJSON1, repJSON2) {
			t.Fatalf("same seed + fixed clock produced non-identical report:\n%s\nvs\n%s", repJSON1, repJSON2)
		}

		_, _, repDiff := runSeeded(20261209)
		if repDiff.SimulationID == rep1.SimulationID {
			t.Fatalf("different seeds produced identical simulation_id %q", rep1.SimulationID)
		}
		if repDiff.EventIDSHA256 != rep2.EventIDSHA256 {
			t.Fatalf("different seed must keep identical event_id_sha256: %q vs %q", repDiff.EventIDSHA256, rep2.EventIDSHA256)
		}
	})
}

func TestTask008AC4_ReconciliationControlsTruncatedAndSinkFailures(t *testing.T) {
	t.Run("CompleteReconciliationAndControlOrder", func(t *testing.T) {
		dataDir := t.TempDir()
		digests := task008PublishBronzePair(t, dataDir, "steam", "m-ac4-ok", nil, task008F008Telemetry())
		in, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-ac4-ok",
		})
		if err != nil {
			t.Fatalf("LoadBronze: %v", err)
		}
		clock := task008NewFakeClock(time.Date(2026, 12, 10, 17, 0, 0, 0, time.UTC))
		sink := &task008RecordingSink{clock: clock}
		report, err := simulator.Run(context.Background(), in, sink, simulator.Options{Speed: 10, Clock: clock})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if report.Status != simulator.StatusComplete || report.Reason != "" || report.FailedEventIndex != nil {
			t.Fatalf("unexpected complete status fields: %+v", report)
		}
		if report.InputCount != report.ExpectedCount+report.RejectedCount || report.SentCount != report.ExpectedCount {
			t.Fatalf("count invariants broken: %+v", report)
		}
		if !slices.Equal(report.ControlsSent, []string{simulator.ControlMatchEnd, simulator.ControlStreamComplete}) {
			t.Fatalf("controls_sent = %v", report.ControlsSent)
		}

		entries := sink.Entries()
		wantKey := fmt.Sprintf(`[%q,"steam","m-ac4-ok"]`, report.SimulationID)
		wantRev := digests.Match.SHA256 + "." + digests.Tel.SHA256
		wantDigest := task008IndependentEventIDDigest([]string{
			`["steam","m-ac4-ok",1]`,
			`["steam","m-ac4-ok",0]`,
			`["steam","m-ac4-ok",2]`,
		})
		if report.EventIDSHA256 != wantDigest {
			t.Fatalf("report digest = %q, want %q", report.EventIDSHA256, wantDigest)
		}
		for idx, wantCtrlType := range []string{simulator.ControlMatchEnd, simulator.ControlStreamComplete} {
			rec := entries[3+idx].Record
			if rec.Envelope != nil || rec.Control == nil {
				t.Fatalf("record %d must be control %s", 3+idx, wantCtrlType)
			}
			if rec.Key != wantKey || rec.Headers.SnapshotID != in.Manifest().SnapshotID || rec.Headers.Revision != wantRev {
				t.Fatalf("control %s key/headers mismatch: key=%q headers=%+v", wantCtrlType, rec.Key, rec.Headers)
			}
			c := rec.Control
			if c.SchemaVersion != 1 || c.ControlType != wantCtrlType || c.SimulationID != report.SimulationID ||
				c.Shard != "steam" || c.MatchID != "m-ac4-ok" || c.Truncated ||
				c.ExpectedCount != 3 || c.SentCount != 3 || c.RejectedCount != 1 || c.EventIDSHA256 != wantDigest {
				t.Fatalf("control %s mismatch: %+v", wantCtrlType, c)
			}
		}
	})

	t.Run("TruncatedWhenLogMatchEndMissingOrRejected", func(t *testing.T) {
		cases := []struct {
			name      string
			telemetry []byte
			wantExp   int64
			wantRej   int64
		}{
			{
				name: "NoLogMatchEnd",
				telemetry: []byte(`[
					{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"},
					{"_T":"LogPlayerTakeDamage","_D":"2026-12-01T00:00:10Z","damage":10}
				]`),
				wantExp: 2, wantRej: 0,
			},
			{
				// Independent counterexample: LogMatchEnd exists in array but has invalid timestamp -> rejected -> truncated=true!
				name: "LogMatchEndRejectedByBrokenTimestamp",
				telemetry: []byte(`[
					{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"},
					{"_T":"LogMatchEnd","_D":"not-a-time"}
				]`),
				wantExp: 1, wantRej: 1,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				task008PublishBronzePair(t, dataDir, "steam", "m-trunc", nil, tc.telemetry)
				in, err := simulator.LoadBronze(dataDir, simulator.Selection{
					SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-trunc",
				})
				if err != nil {
					t.Fatalf("LoadBronze: %v", err)
				}
				clock := task008NewFakeClock(time.Date(2026, 12, 10, 18, 0, 0, 0, time.UTC))
				sink := &task008RecordingSink{clock: clock}
				report, err := simulator.Run(context.Background(), in, sink, simulator.Options{Speed: 10, Clock: clock})
				if err != nil {
					t.Fatalf("Run: %v", err)
				}
				if !report.Truncated {
					t.Fatalf("expected report.Truncated=true for %s", tc.name)
				}
				if report.ExpectedCount != tc.wantExp || report.SentCount != tc.wantExp || report.RejectedCount != tc.wantRej {
					t.Fatalf("counts mismatch: %+v", report)
				}
				entries := sink.Entries()
				for _, rec := range entries[len(entries)-2:] {
					if rec.Record.Control == nil || !rec.Record.Control.Truncated {
						t.Fatalf("control record must have Truncated=true: %+v", rec.Record.Control)
					}
				}
			})
		}
	})

	t.Run("ZeroElapsedAndAllRejectedThroughputIsNull", func(t *testing.T) {
		telemetry := []byte(`[
			{"_T":"LogPlayerTakeDamage","_D":null},
			{"_T":"LogMatchEnd","_D":"bad-ts"}
		]`)
		dataDir := t.TempDir()
		task008PublishBronzePair(t, dataDir, "steam", "m-all-rej", nil, telemetry)
		in, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-all-rej",
		})
		if err != nil {
			t.Fatalf("LoadBronze: %v", err)
		}
		clock := task008NewFakeClock(time.Date(2026, 12, 10, 18, 30, 0, 0, time.UTC))
		sink := &task008RecordingSink{clock: clock}
		report, err := simulator.Run(context.Background(), in, sink, simulator.Options{Speed: 10, Clock: clock})
		if err != nil {
			t.Fatalf("Run all-rejected: %v", err)
		}
		if report.InputCount != 2 || report.ExpectedCount != 0 || report.SentCount != 0 || report.RejectedCount != 2 {
			t.Fatalf("unexpected all-rejected counts: %+v", report)
		}
		if !report.Truncated || report.ElapsedSeconds != 0 || report.EventsPerSec != nil {
			t.Fatalf("expected truncated=true, elapsed=0, events_per_second=nil; got %+v", report)
		}
		if report.EventIDSHA256 != task008IndependentEventIDDigest(nil) {
			t.Fatalf("empty digest = %q, want sha256('')", report.EventIDSHA256)
		}
		rawReport, err := json.Marshal(report)
		if err != nil {
			t.Fatalf("marshal report: %v", err)
		}
		if !bytes.Contains(rawReport, []byte(`"events_per_second":null`)) {
			t.Fatalf("events_per_second must marshal as JSON null when elapsed=0: %s", string(rawReport))
		}
	})

	t.Run("SinkFailureMidStreamStopsAndReportsSourceIndex", func(t *testing.T) {
		dataDir := t.TempDir()
		task008PublishBronzePair(t, dataDir, "steam", "m-sink-mid", nil, task008F008Telemetry())
		in, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-sink-mid",
		})
		if err != nil {
			t.Fatalf("LoadBronze: %v", err)
		}
		sinkBoom := errors.New("broker disconnected")
		clock := task008NewFakeClock(time.Date(2026, 12, 10, 19, 0, 0, 0, time.UTC))
		sink := &task008RecordingSink{
			clock: clock,
			onPublish: func(_ context.Context, call int, _ simulator.Record) error {
				// F008 sorted order is indices [1, 0, 2]; fail call 1 (source event_index 0).
				if call == 1 {
					return sinkBoom
				}
				return nil
			},
		}
		report, err := simulator.Run(context.Background(), in, sink, simulator.Options{Speed: 10, Clock: clock})
		if !errors.Is(err, sinkBoom) {
			t.Fatalf("Run error = %v, want wrapped %v", err, sinkBoom)
		}
		if report.Status != simulator.StatusFailed || report.Reason != simulator.ReasonSink {
			t.Fatalf("status/reason = (%q, %q), want (failed, sink_error)", report.Status, report.Reason)
		}
		if report.FailedEventIndex == nil || *report.FailedEventIndex != 0 {
			t.Fatalf("failed_event_index = %v, want source index 0 (not sorted position 1)", report.FailedEventIndex)
		}
		if report.SentCount != 1 || report.ExpectedCount != 3 || report.RejectedCount != 1 || report.InputCount != 4 {
			t.Fatalf("counts mismatch after mid-stream failure: %+v", report)
		}
		if len(report.ControlsSent) != 0 || sink.Calls() != 2 {
			t.Fatalf("expected 0 controls and 2 total sink calls, got controls=%v calls=%d", report.ControlsSent, sink.Calls())
		}
		wantDigest := task008IndependentEventIDDigest([]string{`["steam","m-sink-mid",1]`})
		if report.EventIDSHA256 != wantDigest {
			t.Fatalf("digest must cover only acknowledged event: got %q, want %q", report.EventIDSHA256, wantDigest)
		}
	})

	t.Run("SinkFailureOnControlRecords", func(t *testing.T) {
		dataDir := t.TempDir()
		task008PublishBronzePair(t, dataDir, "steam", "m-sink-ctrl", nil, task008F008Telemetry())
		in, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-sink-ctrl",
		})
		if err != nil {
			t.Fatalf("LoadBronze: %v", err)
		}

		for _, tc := range []struct {
			name         string
			failCall     int
			wantControls []string
		}{
			{"FailOnMatchEnd", 3, []string{}},
			{"FailOnStreamComplete", 4, []string{simulator.ControlMatchEnd}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctrlErr := errors.New("control ack failed")
				clock := task008NewFakeClock(time.Date(2026, 12, 10, 19, 30, 0, 0, time.UTC))
				sink := &task008RecordingSink{
					clock: clock,
					onPublish: func(_ context.Context, call int, _ simulator.Record) error {
						if call == tc.failCall {
							return ctrlErr
						}
						return nil
					},
				}
				report, err := simulator.Run(context.Background(), in, sink, simulator.Options{Speed: 10, Clock: clock})
				if !errors.Is(err, ctrlErr) {
					t.Fatalf("error = %v, want %v", err, ctrlErr)
				}
				if report.Status != simulator.StatusFailed || report.Reason != simulator.ReasonSink {
					t.Fatalf("status/reason = (%q, %q), want (failed, sink_error)", report.Status, report.Reason)
				}
				if report.FailedEventIndex != nil {
					t.Fatalf("all events were acked; failed_event_index must be nil, got %d", *report.FailedEventIndex)
				}
				if report.SentCount != 3 || !slices.Equal(report.ControlsSent, tc.wantControls) {
					t.Fatalf("sent=%d controls=%v, want sent=3 controls=%v", report.SentCount, report.ControlsSent, tc.wantControls)
				}
			})
		}
	})

	t.Run("RetryingSinkPreservesEventIDAndIngestionTime", func(t *testing.T) {
		dataDir := t.TempDir()
		task008PublishBronzePair(t, dataDir, "steam", "m-retry", nil, task008F008Telemetry())
		in, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-retry",
		})
		if err != nil {
			t.Fatalf("LoadBronze: %v", err)
		}

		// Transient failure: fails twice on event call 1, succeeds on 3rd attempt.
		clock := task008NewFakeClock(time.Date(2026, 12, 10, 20, 0, 0, 0, time.UTC))
		downstream := &task008RecordingSink{clock: clock}
		retrySink := &task008RetryingSink{
			maxAttempts: 3,
			clock:       clock,
			retryDelay:  100 * time.Millisecond,
			failLeft:    map[int]int{1: 2},
			downstream:  downstream,
		}
		report, err := simulator.Run(context.Background(), in, retrySink, simulator.Options{Speed: 10, Clock: clock})
		if err != nil {
			t.Fatalf("transient retry Run failed: %v", err)
		}
		if report.Status != simulator.StatusComplete || report.SentCount != 3 {
			t.Fatalf("transient retry report mismatch: %+v", report)
		}
		attempts := retrySink.attempts[1]
		if len(attempts) != 3 {
			t.Fatalf("expected 3 retry attempts on call 1, got %d", len(attempts))
		}
		for i := 1; i < len(attempts); i++ {
			a0, ai := attempts[0].Envelope, attempts[i].Envelope
			if a0.EventID != ai.EventID || a0.SimulationID != ai.SimulationID || a0.IngestionTime != ai.IngestionTime {
				t.Fatalf("retry attempt %d altered identity/ingestion_time: %+v vs %+v", i, a0, ai)
			}
		}

		// Exhausted retries: fails all 3 attempts on call 1 -> session failed.
		clock2 := task008NewFakeClock(time.Date(2026, 12, 10, 20, 10, 0, 0, time.UTC))
		retryFail := &task008RetryingSink{
			maxAttempts: 3,
			clock:       clock2,
			retryDelay:  100 * time.Millisecond,
			failLeft:    map[int]int{1: 5},
			downstream:  &task008RecordingSink{clock: clock2},
		}
		repFail, err := simulator.Run(context.Background(), in, retryFail, simulator.Options{Speed: 10, Clock: clock2})
		if err == nil {
			t.Fatalf("exhausted retry Run succeeded unexpectedly")
		}
		if repFail.Status != simulator.StatusFailed || repFail.Reason != simulator.ReasonSink ||
			repFail.FailedEventIndex == nil || *repFail.FailedEventIndex != 0 || len(repFail.ControlsSent) != 0 {
			t.Fatalf("exhausted retry report mismatch: %+v", repFail)
		}
	})

	t.Run("ContextCanceledDuringWait", func(t *testing.T) {
		dataDir := t.TempDir()
		task008PublishBronzePair(t, dataDir, "steam", "m-cancel", nil, task008F008Telemetry())
		in, err := simulator.LoadBronze(dataDir, simulator.Selection{
			SourceType: simulator.SourceSteam, Shard: "steam", MatchID: "m-cancel",
		})
		if err != nil {
			t.Fatalf("LoadBronze: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		clock := task008NewFakeClock(time.Date(2026, 12, 10, 21, 0, 0, 0, time.UTC))
		clock.onSleep = func(_ context.Context, call int, _ time.Duration) error {
			if call == 1 {
				cancel()
			}
			return nil
		}
		sink := &task008RecordingSink{clock: clock}
		report, err := simulator.Run(ctx, in, sink, simulator.Options{Speed: 10, Clock: clock})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
		if report.Status != simulator.StatusFailed || report.Reason != simulator.ReasonCanceled {
			t.Fatalf("status/reason = (%q, %q), want (failed, canceled)", report.Status, report.Reason)
		}
		if report.FailedEventIndex == nil || *report.FailedEventIndex != 0 || report.SentCount != 1 || len(report.ControlsSent) != 0 {
			t.Fatalf("cancel report mismatch: %+v", report)
		}
	})
}

func TestTask008CLI_EndToEndOfflineAndSafety(t *testing.T) {
	binDir := t.TempDir()
	simBin := task008BuildSimulator(t, binDir)

	t.Run("SteamF008ReplayAndNoSecretLeak", func(t *testing.T) {
		dataDir := t.TempDir()
		outDir := filepath.Join(t.TempDir(), "session-f008")
		digests := task008PublishBronzePair(t, dataDir, "steam", "m-cli-f008", nil, task008F008Telemetry())
		bronzeBefore := task008TreeChecksums(t, filepath.Join(dataDir, "bronze"))

		const canarySecret = "task008-canary-api-key-do-not-leak"
		res := task008RunSimulatorCLI(t, simBin, dataDir,
			[]string{"PUBG_API_KEY=" + canarySecret},
			"--source", "steam",
			"--match-id", "m-cli-f008",
			"--speed", "30",
			"--data-dir", dataDir,
			"--out-dir", outDir,
		)
		if res.ExitCode != 0 {
			t.Fatalf("CLI exit=%d, want 0\nstdout=%s\nstderr=%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		task008AssertTreeUnchanged(t, filepath.Join(dataDir, "bronze"), bronzeBefore)

		manifestRaw, err := os.ReadFile(filepath.Join(outDir, "manifest.json"))
		if err != nil {
			t.Fatalf("read manifest.json: %v", err)
		}
		recordsRaw, err := os.ReadFile(filepath.Join(outDir, "records.jsonl"))
		if err != nil {
			t.Fatalf("read records.jsonl: %v", err)
		}
		reportRaw, err := os.ReadFile(filepath.Join(outDir, "report.json"))
		if err != nil {
			t.Fatalf("read report.json: %v", err)
		}
		for name, content := range map[string]string{
			"stdout":        res.Stdout,
			"stderr":        res.Stderr,
			"manifest.json": string(manifestRaw),
			"records.jsonl": string(recordsRaw),
			"report.json":   string(reportRaw),
		} {
			if strings.Contains(content, canarySecret) {
				t.Fatalf("secret leaked in %s", name)
			}
		}

		var manifest simulator.Manifest
		if err := json.Unmarshal(manifestRaw, &manifest); err != nil {
			t.Fatalf("unmarshal manifest.json: %v", err)
		}
		var report simulator.Report
		if err := json.Unmarshal(reportRaw, &report); err != nil {
			t.Fatalf("unmarshal report.json: %v", err)
		}
		wantRev := digests.Match.SHA256 + "." + digests.Tel.SHA256
		if report.Status != simulator.StatusComplete || report.SnapshotID != manifest.SnapshotID || report.Revision != wantRev {
			t.Fatalf("report header mismatch: %+v", report)
		}
		if report.InputCount != 4 || report.ExpectedCount != 3 || report.SentCount != 3 || report.RejectedCount != 1 || report.Truncated {
			t.Fatalf("report counts mismatch: %+v", report)
		}
		if report.ElapsedSeconds <= 0 || report.EventsPerSec == nil || *report.EventsPerSec <= 0 {
			t.Fatalf("expected positive elapsed and throughput for 30s/30x replay: %+v", report)
		}

		lines := bytes.Split(bytes.TrimSpace(recordsRaw), []byte("\n"))
		if len(lines) != 5 {
			t.Fatalf("records.jsonl has %d lines, want 5", len(lines))
		}
		type jsonlLine struct {
			Key     string            `json:"key"`
			Headers simulator.Headers `json:"headers"`
			Value   json.RawMessage   `json:"value"`
		}
		wantIndices := []int64{1, 0, 2}
		var simTimes []time.Time
		for i := 0; i < 3; i++ {
			var jl jsonlLine
			if err := json.Unmarshal(lines[i], &jl); err != nil {
				t.Fatalf("unmarshal jsonl line %d: %v", i, err)
			}
			if jl.Headers.SnapshotID != manifest.SnapshotID || jl.Headers.Revision != wantRev {
				t.Fatalf("line %d headers mismatch: %+v", i, jl.Headers)
			}
			env := task008AssertEnvelopeJSON(t, jl.Value, simulator.SourceSteam, nil)
			if env.EventIndex != wantIndices[i] {
				t.Fatalf("line %d event_index = %d, want %d", i, env.EventIndex, wantIndices[i])
			}
			ts, _ := time.Parse(time.RFC3339Nano, env.SimulationTime)
			simTimes = append(simTimes, ts)
		}
		if simTimes[1].Sub(simTimes[0]) != time.Second || !simTimes[2].Equal(simTimes[1]) {
			t.Fatalf("F008 at 30x simulation_time offsets must be 0s, 1s, 1s; got %v", simTimes)
		}
		for i, wantCtrl := range []string{simulator.ControlMatchEnd, simulator.ControlStreamComplete} {
			var jl jsonlLine
			if err := json.Unmarshal(lines[3+i], &jl); err != nil {
				t.Fatalf("unmarshal control line %d: %v", 3+i, err)
			}
			var ctrl simulator.Control
			if err := json.Unmarshal(jl.Value, &ctrl); err != nil {
				t.Fatalf("unmarshal control value %d: %v", 3+i, err)
			}
			if ctrl.ControlType != wantCtrl || ctrl.EventIDSHA256 != report.EventIDSHA256 || ctrl.SentCount != 3 || ctrl.RejectedCount != 1 {
				t.Fatalf("control %s mismatch: %+v", wantCtrl, ctrl)
			}
		}
	})

	t.Run("TournamentProvenCLIAndUnprovenRejection", func(t *testing.T) {
		dataDir := t.TempDir()
		fastTelemetry := []byte(`[
			{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00.000Z"},
			{"_T":"LogMatchEnd","_D":"2026-12-01T00:00:00.050Z"}
		]`)
		digests := task008PublishBronzePair(t, dataDir, "tournament", "m-cli-t1", nil, fastTelemetry)
		task008SaveTournamentFixture(t, dataDir, "snap-cli", "run-cli", "tourney-cli", "tournament", "m-cli-t1", digests.Manifest.SHA256)
		bronzeBefore := task008TreeChecksums(t, filepath.Join(dataDir, "bronze"))

		outOK := filepath.Join(t.TempDir(), "tour-ok")
		resOK := task008RunSimulatorCLI(t, simBin, dataDir, nil,
			"--source", "tournament",
			"--shard", "tournament",
			"--match-id", "m-cli-t1",
			"--tournament-id", "tourney-cli",
			"--sources-snapshot", "snap-cli",
			"--speed", "10",
			"--data-dir", dataDir,
			"--out-dir", outOK,
		)
		if resOK.ExitCode != 0 {
			t.Fatalf("tournament CLI exit=%d, want 0\nstderr=%s", resOK.ExitCode, resOK.Stderr)
		}
		var rep simulator.Report
		repRaw, err := os.ReadFile(filepath.Join(outOK, "report.json"))
		if err != nil {
			t.Fatalf("read tournament report: %v", err)
		}
		if err := json.Unmarshal(repRaw, &rep); err != nil {
			t.Fatalf("unmarshal tournament report: %v", err)
		}
		if rep.SourceType != simulator.SourceTournament || rep.TournamentID == nil || *rep.TournamentID != "tourney-cli" {
			t.Fatalf("unexpected tournament report: %+v", rep)
		}

		// Without valid provenance snapshot, CLI must fail with exit 1.
		outBad := filepath.Join(t.TempDir(), "tour-bad")
		resBad := task008RunSimulatorCLI(t, simBin, dataDir, nil,
			"--source", "tournament",
			"--shard", "tournament",
			"--match-id", "m-cli-t1",
			"--tournament-id", "tourney-cli",
			"--sources-snapshot", "missing-snapshot",
			"--data-dir", dataDir,
			"--out-dir", outBad,
		)
		if resBad.ExitCode != 1 {
			t.Fatalf("unproven tournament CLI exit=%d, want 1", resBad.ExitCode)
		}
		task008AssertTreeUnchanged(t, filepath.Join(dataDir, "bronze"), bronzeBefore)
	})

	t.Run("TournamentMultiDiscoveryCLIAndConflictRejection", func(t *testing.T) {
		// CR-008-01 end-to-end CLI check: two runs for the same tournament succeed
		// and emit one E sequence; two competing tournaments fail from both sides.
		dataDir := t.TempDir()
		fastTelemetry := []byte(`[
			{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00.000Z"},
			{"_T":"LogMatchEnd","_D":"2026-12-01T00:00:00.050Z"}
		]`)
		digests := task008PublishBronzePair(t, dataDir, "tournament", "m-cli-multi", nil, fastTelemetry)
		store := storage.New(dataDir)
		t1 := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
		t2 := time.Date(2026, 12, 1, 2, 0, 0, 0, time.UTC)
		t3 := time.Date(2026, 12, 1, 3, 0, 0, 0, time.UTC)
		keys := []storage.MatchKey{{Shard: "tournament", MatchID: "m-cli-multi"}}
		detailRaw := task008TournamentDetailJSON("tourney-cli", "m-cli-multi")
		if err := store.SaveDetail("tourney-cli", "run-1", "mock", detailRaw, t1, keys); err != nil {
			t.Fatalf("save run-1 detail: %v", err)
		}
		if err := store.SaveDetail("tourney-cli", "run-2", "mock", detailRaw, t2, keys); err != nil {
			t.Fatalf("save run-2 detail: %v", err)
		}
		rivalRaw := task008TournamentDetailJSON("tourney-rival", "m-cli-multi")
		if err := store.SaveDetail("tourney-rival", "run-3", "mock", rivalRaw, t3, keys); err != nil {
			t.Fatalf("save rival detail: %v", err)
		}

		line1 := task008TournamentSourceLine(t, "run-1", "tourney-cli", "tournament", "m-cli-multi", digests.Manifest.SHA256, t1)
		line2 := task008TournamentSourceLine(t, "run-2", "tourney-cli", "tournament", "m-cli-multi", digests.Manifest.SHA256, t2)
		line3 := task008TournamentSourceLine(t, "run-3", "tourney-rival", "tournament", "m-cli-multi", digests.Manifest.SHA256, t3)
		if err := store.SaveSources("snap-cli-multi", append(append([]byte(nil), line2...), line1...)); err != nil {
			t.Fatalf("save snap-cli-multi: %v", err)
		}
		if err := store.SaveSources("snap-cli-conflict", append(append([]byte(nil), line1...), line3...)); err != nil {
			t.Fatalf("save snap-cli-conflict: %v", err)
		}

		bronzeBefore := task008TreeChecksums(t, filepath.Join(dataDir, "bronze"))
		snapsBefore := task008TreeChecksums(t, filepath.Join(dataDir, "snapshots"))

		outOK := filepath.Join(t.TempDir(), "multi-ok")
		resOK := task008RunSimulatorCLI(t, simBin, dataDir, nil,
			"--source", "tournament",
			"--shard", "tournament",
			"--match-id", "m-cli-multi",
			"--tournament-id", "tourney-cli",
			"--sources-snapshot", "snap-cli-multi",
			"--speed", "10",
			"--data-dir", dataDir,
			"--out-dir", outOK,
		)
		if resOK.ExitCode != 0 {
			t.Fatalf("multi-discovery CLI exit=%d, want 0\nstderr=%s", resOK.ExitCode, resOK.Stderr)
		}
		repRaw, err := os.ReadFile(filepath.Join(outOK, "report.json"))
		if err != nil {
			t.Fatalf("read report.json: %v", err)
		}
		var rep simulator.Report
		if err := json.Unmarshal(repRaw, &rep); err != nil {
			t.Fatalf("unmarshal report.json: %v", err)
		}
		if rep.Status != simulator.StatusComplete || rep.SourceType != simulator.SourceTournament ||
			rep.TournamentID == nil || *rep.TournamentID != "tourney-cli" || rep.SentCount != 2 || rep.ExpectedCount != 2 {
			t.Fatalf("unexpected multi-discovery CLI report: %+v", rep)
		}
		recordsRaw, err := os.ReadFile(filepath.Join(outOK, "records.jsonl"))
		if err != nil {
			t.Fatalf("read records.jsonl: %v", err)
		}
		lines := bytes.Split(bytes.TrimSpace(recordsRaw), []byte("\n"))
		if len(lines) != 4 {
			t.Fatalf("multi-discovery CLI records.jsonl has %d lines, want 4 (2 events + 2 controls)", len(lines))
		}

		// Both competing tournament IDs must be rejected on conflicting sources.jsonl.
		for _, claimedTID := range []string{"tourney-cli", "tourney-rival"} {
			outConflict := filepath.Join(t.TempDir(), "conflict-"+claimedTID)
			resConflict := task008RunSimulatorCLI(t, simBin, dataDir, nil,
				"--source", "tournament",
				"--shard", "tournament",
				"--match-id", "m-cli-multi",
				"--tournament-id", claimedTID,
				"--sources-snapshot", "snap-cli-conflict",
				"--speed", "10",
				"--data-dir", dataDir,
				"--out-dir", outConflict,
			)
			if resConflict.ExitCode != 1 {
				t.Fatalf("conflicting tournament CLI (%s) exit=%d, want 1", claimedTID, resConflict.ExitCode)
			}
			if _, err := os.Stat(outConflict); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("output dir %s should not be created on conflicting tournament link", outConflict)
			}
		}

		task008AssertTreeUnchanged(t, filepath.Join(dataDir, "bronze"), bronzeBefore)
		task008AssertTreeUnchanged(t, filepath.Join(dataDir, "snapshots"), snapsBefore)
	})

	t.Run("UsageErrorsReturnExit2", func(t *testing.T) {
		outDir := filepath.Join(t.TempDir(), "unused")
		cases := []struct {
			name string
			args []string
		}{
			{"MissingRequiredFlags", []string{}},
			{"InvalidSource", []string{"--source", "other", "--match-id", "m1", "--out-dir", outDir}},
			{"SpeedZero", []string{"--source", "steam", "--match-id", "m1", "--speed", "0", "--out-dir", outDir}},
			{"SpeedNegative", []string{"--source", "steam", "--match-id", "m1", "--speed", "-5", "--out-dir", outDir}},
			{"SpeedNaN", []string{"--source", "steam", "--match-id", "m1", "--speed", "NaN", "--out-dir", outDir}},
			{"SpeedInf", []string{"--source", "steam", "--match-id", "m1", "--speed", "Inf", "--out-dir", outDir}},
			{"UnexpectedPositionalArg", []string{"--source", "steam", "--match-id", "m1", "--out-dir", outDir, "extra"}},
			{"SteamWithTournamentID", []string{"--source", "steam", "--match-id", "m1", "--tournament-id", "t1", "--out-dir", outDir}},
			{"TournamentWithSteamShard", []string{"--source", "tournament", "--shard", "steam", "--match-id", "m1", "--tournament-id", "t1", "--sources-snapshot", "s1", "--out-dir", outDir}},
			{"UnsafeMatchID", []string{"--source", "steam", "--match-id", "../bad", "--out-dir", outDir}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				res := task008RunSimulatorCLI(t, simBin, "", nil, tc.args...)
				if res.ExitCode != 2 {
					t.Fatalf("case %s exit=%d, want 2\nstderr=%s", tc.name, res.ExitCode, res.Stderr)
				}
			})
		}
	})

	t.Run("SafetyRefusesOutDirInBronzeSymlinkOrExistingDirAndCorruptBronze", func(t *testing.T) {
		dataDir := t.TempDir()
		fastTelemetry := []byte(`[{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"}]`)
		task008PublishBronzePair(t, dataDir, "steam", "m-safe", nil, fastTelemetry)
		bronzeBefore := task008TreeChecksums(t, filepath.Join(dataDir, "bronze"))

		// 1. Direct child inside Bronze must be refused.
		resInBronze := task008RunSimulatorCLI(t, simBin, dataDir, nil,
			"--source", "steam", "--match-id", "m-safe",
			"--data-dir", dataDir,
			"--out-dir", filepath.Join(dataDir, "bronze", "forbidden"),
		)
		if resInBronze.ExitCode != 1 {
			t.Fatalf("out-dir inside bronze exit=%d, want 1", resInBronze.ExitCode)
		}

		// 2. Symlink pointing into Bronze must also be refused.
		symDir := filepath.Join(t.TempDir(), "bronze-link")
		if err := os.Symlink(filepath.Join(dataDir, "bronze"), symDir); err == nil {
			resSym := task008RunSimulatorCLI(t, simBin, dataDir, nil,
				"--source", "steam", "--match-id", "m-safe",
				"--data-dir", dataDir,
				"--out-dir", filepath.Join(symDir, "forbidden-sym"),
			)
			if resSym.ExitCode != 1 {
				t.Fatalf("symlinked out-dir inside bronze exit=%d, want 1", resSym.ExitCode)
			}
		}

		// 3. Existing out-dir must not be overwritten.
		existingOut := t.TempDir()
		sentinel := filepath.Join(existingOut, "keep.txt")
		if err := os.WriteFile(sentinel, []byte("keep"), 0o600); err != nil {
			t.Fatalf("write sentinel: %v", err)
		}
		resExist := task008RunSimulatorCLI(t, simBin, dataDir, nil,
			"--source", "steam", "--match-id", "m-safe",
			"--data-dir", dataDir,
			"--out-dir", existingOut,
		)
		if resExist.ExitCode != 1 {
			t.Fatalf("existing out-dir exit=%d, want 1", resExist.ExitCode)
		}
		if _, err := os.Stat(filepath.Join(existingOut, "records.jsonl")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("existing out-dir was modified with records.jsonl")
		}
		task008AssertTreeUnchanged(t, filepath.Join(dataDir, "bronze"), bronzeBefore)

		// 4. Corrupted Bronze telemetry checksum must fail with exit 1.
		telPath := storage.New(dataDir).Path(storage.Telemetry, "steam", "m-safe")
		if err := os.WriteFile(telPath, []byte(`[{"_T":"LogMatchEnd","_D":"2026-12-01T00:00:01Z"}]`), 0o600); err != nil {
			t.Fatalf("corrupt telemetry: %v", err)
		}
		corruptOut := filepath.Join(t.TempDir(), "corrupt-out")
		resCorrupt := task008RunSimulatorCLI(t, simBin, dataDir, nil,
			"--source", "steam", "--match-id", "m-safe",
			"--data-dir", dataDir,
			"--out-dir", corruptOut,
		)
		if resCorrupt.ExitCode != 1 {
			t.Fatalf("corrupted bronze exit=%d, want 1", resCorrupt.ExitCode)
		}
		if _, err := os.Stat(corruptOut); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("output dir should not be created when Bronze verification fails")
		}
	})

	t.Run("SafetyRefusesSymlinkParentDotDotTraversal", func(t *testing.T) {
		// CR-008-02 counterexample:
		// Existing empty work/out, symlink work/link -> abs(data/bronze/matches),
		// non-existent data/bronze/out, literal --out-dir work/link/../out.
		// Must fail cleanly without creating data/bronze/out or writing into work/out.
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		fastTelemetry := []byte(`[
			{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00.000Z"},
			{"_T":"LogMatchEnd","_D":"2026-12-01T00:00:00.050Z"}
		]`)
		task008PublishBronzePair(t, dataDir, "steam", "m-cr00802", nil, fastTelemetry)
		bronzeDir := filepath.Join(dataDir, "bronze")
		bronzeBefore := task008TreeChecksums(t, bronzeDir)

		bronzeOut := filepath.Join(bronzeDir, "out")
		if _, err := os.Lstat(bronzeOut); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("precondition failed: %s already exists (err=%v)", bronzeOut, err)
		}

		workDir := filepath.Join(root, "work")
		workOut := filepath.Join(workDir, "out")
		if err := os.MkdirAll(workOut, 0o700); err != nil {
			t.Fatalf("mkdir work/out: %v", err)
		}
		matchesAbs, err := filepath.Abs(filepath.Join(bronzeDir, "matches"))
		if err != nil {
			t.Fatalf("abs bronze/matches: %v", err)
		}
		linkPath := filepath.Join(workDir, "link")
		if err := os.Symlink(matchesAbs, linkPath); err != nil {
			if runtime.GOOS == "windows" {
				t.Skipf("symlink unsupported on windows: %v", err)
			}
			t.Fatalf("create symlink %s -> %s: %v", linkPath, matchesAbs, err)
		}
		workOutBefore := task008TreeChecksums(t, workOut)

		// Pass literal "work/link/../out" without filepath.Join/Clean so the CLI
		// receives the uncleaned traversal path directly.
		res := task008RunSimulatorCLI(t, simBin, root, nil,
			"--source", "steam",
			"--match-id", "m-cr00802",
			"--data-dir", dataDir,
			"--out-dir", "work/link/../out",
		)
		if res.ExitCode != 1 {
			t.Fatalf("symlink + .. traversal out-dir exit=%d, want 1\nstdout=%s\nstderr=%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if _, err := os.Lstat(bronzeOut); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Bronze mutated: %s was created (err=%v)", bronzeOut, err)
		}
		task008AssertTreeUnchanged(t, bronzeDir, bronzeBefore)
		task008AssertTreeUnchanged(t, workOut, workOutBefore)
		entries, err := os.ReadDir(workOut)
		if err != nil {
			t.Fatalf("read work/out: %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("existing work/out was modified with %d entries", len(entries))
		}
	})
}

func TestTask008Regression_ConcurrentRunsShareInputRaceFree(t *testing.T) {
	dataDir := t.TempDir()
	task008PublishBronzePair(t, dataDir, "steam", "m-race", nil, task008F008Telemetry())
	bronzeBefore := task008TreeChecksums(t, filepath.Join(dataDir, "bronze"))

	in, err := simulator.LoadBronze(dataDir, simulator.Selection{
		SourceType: simulator.SourceSteam,
		Shard:      "steam",
		MatchID:    "m-race",
	})
	if err != nil {
		t.Fatalf("LoadBronze: %v", err)
	}

	const workers = 6
	reports := make([]simulator.Report, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			clk := task008NewFakeClock(time.Date(2026, 12, 10, 22, 0, 0, 0, time.UTC))
			sink := &task008RecordingSink{clock: clk}
			reports[idx], errs[idx] = simulator.Run(context.Background(), in, sink, simulator.Options{
				Speed: 10,
				Clock: clk,
			})
		}(i)
	}
	wg.Wait()

	seenSimIDs := map[string]bool{}
	wantDigest := task008IndependentEventIDDigest([]string{
		`["steam","m-race",1]`,
		`["steam","m-race",0]`,
		`["steam","m-race",2]`,
	})
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d error: %v", i, errs[i])
		}
		rep := reports[i]
		if rep.Status != simulator.StatusComplete || rep.SentCount != 3 || rep.EventIDSHA256 != wantDigest {
			t.Fatalf("worker %d unexpected report: %+v", i, rep)
		}
		if seenSimIDs[rep.SimulationID] {
			t.Fatalf("duplicate simulation_id across concurrent runs: %q", rep.SimulationID)
		}
		seenSimIDs[rep.SimulationID] = true
	}
	task008AssertTreeUnchanged(t, filepath.Join(dataDir, "bronze"), bronzeBefore)
}
