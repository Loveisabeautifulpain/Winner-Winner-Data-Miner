package main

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
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/collector"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
)

// The replay feeds recorded response bodies through the collect command. It is
// the only output of this file that may reach a log, so failures are reduced to
// one of these codes: never print an ID, a path, a URL, a payload or an error.
const (
	replayMatchJSON     = "MATCH_JSON"
	replayMatchID       = "MATCH_ID"
	replayAsset         = "ASSET"
	replayTelemetryJSON = "TELEMETRY_JSON"
	replayEmpty         = "EMPTY"
	replaySize          = "SIZE"
	replayRedirect      = "REDIRECT"
	replayAuth          = "AUTH"
	replayTimeout       = "TIMEOUT"
	replayWrite         = "WRITE"
	replayChecksum      = "CHECKSUM"
	replayManifest      = "MANIFEST"
	replaySummary       = "SUMMARY"
	replayRerun         = "RERUN"
	replayExtraGet      = "EXTRA_GET"
	replayOther         = "OTHER"
)

// TestLocalReplay003 needs WWDM_REPLAY, a folder with matches/ and telemetry/
// holding the same relative paths [shard/]<id>.json, and WWDM_LIMIT, the exact
// number of such pairs.
func TestLocalReplay003(t *testing.T) {
	root := os.Getenv("WWDM_REPLAY")
	if root == "" {
		t.Skip("WWDM_REPLAY is not set")
	}
	limit, err := strconv.Atoi(os.Getenv("WWDM_LIMIT"))
	if err != nil || limit <= 0 {
		t.Fatalf("REPLAY_FAIL reason=%s", replayOther)
	}
	verified, reason := replayAll(t, root, limit)
	if reason != "" {
		t.Fatalf("REPLAY_FAIL reason=%s", reason)
	}
	fmt.Printf("REPLAY_OK pairs=%d\n", verified)
}

type replayPair struct {
	shard, id        string
	match, telemetry string // paths
}

// replayAll returns the number of verified pairs, and a code if one failed.
func replayAll(t *testing.T, root string, limit int) (verified int, reason string) {
	pairs, err := findReplayPairs(root)
	if err != nil || len(pairs) != limit {
		return 0, replayOther
	}
	for _, p := range pairs {
		if reason := replayOne(p, t.TempDir(), pubg.DefaultMaxBodyBytes); reason != "" {
			return verified, reason
		}
		verified++
	}
	return verified, ""
}

func findReplayPairs(root string) ([]replayPair, error) {
	var pairs []replayPair
	matches := filepath.Join(root, "matches")
	err := filepath.WalkDir(matches, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() || filepath.Ext(path) != ".json" {
			return err
		}
		rel, err := filepath.Rel(matches, path)
		if err != nil {
			return err
		}
		telemetry := filepath.Join(root, "telemetry", rel)
		if info, err := os.Lstat(telemetry); err != nil || !info.Mode().IsRegular() {
			return nil // not a pair
		}
		shard := "steam"
		if dir := filepath.Dir(rel); dir != "." {
			shard = filepath.Base(dir)
		}
		pairs = append(pairs, replayPair{shard, strings.TrimSuffix(filepath.Base(rel), ".json"), path, telemetry})
		return nil
	})
	return pairs, err
}

// replayTransport answers one GET each for a match and its telemetry. It never
// touches the network.
type replayTransport struct {
	bodies map[string][]byte // by URL

	mu    sync.Mutex
	gets  map[string]int
	total int  // requests of any method
	auth  bool // a request carried a key
}

func (r *replayTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	url := req.URL.String()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gets == nil {
		r.gets = map[string]int{}
	}
	r.total++
	r.auth = r.auth || req.Header.Get("Authorization") != ""
	if req.Method != http.MethodGet {
		return nil, errors.New("unexpected method")
	}
	r.gets[url]++
	body, ok := r.bodies[url]
	if !ok {
		return nil, errors.New("unexpected request")
	}
	return &http.Response{
		StatusCode: http.StatusOK, Header: http.Header{}, ContentLength: int64(len(body)),
		Body: io.NopCloser(bytes.NewReader(body)), Request: req,
	}, nil
}

// replayClock never really waits.
type replayClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *replayClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *replayClock) Sleep(ctx context.Context, d time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d > 0 {
		c.now = c.now.Add(d)
	}
	return ctx.Err()
}

// replayOne collects a pair into an empty data root twice and returns a code
// if anything differs from the contract. maxBody limits each recording, both as
// stored and after decompression, and is also the limit given to collect.
func replayOne(p replayPair, data string, maxBody int64) string {
	rawMatch, match, reason := readRecording(p.match, maxBody, replayMatchJSON)
	if reason != "" {
		return reason
	}
	rawTelemetry, telemetry, reason := readRecording(p.telemetry, maxBody, replayTelemetryJSON)
	if reason != "" {
		return reason
	}
	if discovery.ValidateComponent("shard", p.shard) != nil || discovery.ValidateComponent("match ID", p.id) != nil {
		return replayMatchID
	}
	telemetryURL, err := pubg.CheckMatch(match, p.shard, p.id)
	if err != nil {
		return replayReason(err)
	}
	matchURL := "https://api.pubg.com/shards/" + p.shard + "/matches/" + p.id

	clock := &replayClock{now: fixedNow()}
	records := discovery.BuildRecords(p.shard, discovery.SourceIDsFile, []string{p.id}, clock.Now())
	snapshot, err := discovery.WriteSnapshot(data, "replay1", records)
	if err != nil {
		return replayWrite
	}
	collect := func(runID string, transport *replayTransport) int {
		// The output names IDs and paths, so it is dropped.
		return runWith([]string{"collect", "--snapshot", snapshot, "--data-dir", data, "--run-id", runID,
			"--max-body-bytes", strconv.FormatInt(maxBody, 10)}, io.Discard, io.Discard,
			deps{now: clock.Now, getenv: func(string) string { return "" }, transport: transport, clock: clock})
	}

	first := &replayTransport{bodies: map[string][]byte{matchURL: rawMatch, telemetryURL: rawTelemetry}}
	code := collect("replay1", first)
	if first.auth {
		return replayAuth
	}
	result, reason := replayResult(data, "replay1")
	if reason != "" {
		return reason
	}
	if result.Outcome != pubg.OutcomeComplete {
		return replayCode(result.Stage, result.Reason)
	}
	if code != exitOK || result.Shard != p.shard || result.MatchID != p.id {
		return replayOther
	}
	if first.total != 2 || first.gets[matchURL] != 1 || first.gets[telemetryURL] != 1 {
		return replayExtraGet
	}
	if !replaySummaryIs(data, "replay1", 1, 0) {
		return replaySummary
	}
	fetchedAt := clock.Now()
	if reason := checkReplayFiles(p, data, match, telemetry, fetchedAt); reason != "" {
		return reason
	}

	second := &replayTransport{}
	code = collect("replay2", second)
	if second.total != 0 {
		return replayExtraGet
	}
	result, reason = replayResult(data, "replay2")
	if reason != "" || code != exitOK || result.Outcome != pubg.OutcomeSkipped || result.Shard != p.shard || result.MatchID != p.id ||
		!replaySummaryIs(data, "replay2", 0, 1) {
		return replayRerun
	}
	return checkReplayFiles(p, data, match, telemetry, fetchedAt)
}

// readRecording returns a recording as stored and after undoing gzip, in case
// it kept the compressed body. It never holds more than limit+1 bytes of
// either. invalid is the code for broken gzip data.
func readRecording(path string, limit int64, invalid string) (raw, plain []byte, reason string) {
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, replayOther
	}
	defer file.Close()
	raw, err = io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, nil, replayOther
	}
	if int64(len(raw)) > limit {
		return nil, nil, replaySize
	}
	if !bytes.HasPrefix(raw, []byte("\x1f\x8b")) {
		return raw, raw, ""
	}
	unzipped, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, nil, invalid
	}
	plain, err = io.ReadAll(io.LimitReader(unzipped, limit+1))
	if err != nil {
		return nil, nil, invalid
	}
	if int64(len(plain)) > limit {
		return nil, nil, replaySize
	}
	return raw, plain, ""
}

// replayResult reads the only line of results.jsonl.
func replayResult(data, runID string) (result pubg.Result, reason string) {
	raw, err := os.ReadFile(pubg.ResultsPath(data, runID))
	if err != nil {
		return result, replayWrite
	}
	if bytes.Count(raw, []byte("\n")) != 1 || json.Unmarshal(raw, &result) != nil {
		return result, replaySummary
	}
	return result, ""
}

func replaySummaryIs(data, runID string, complete, skipped int) bool {
	raw, err := os.ReadFile(collector.SummaryPath(data, runID))
	var s collector.Summary
	return err == nil && json.Unmarshal(raw, &s) == nil && s.RunID == runID && s.UniqueIDs == 1 &&
		s.Attempted == complete && s.Complete == complete && s.Skipped == skipped && s.Failed == 0 && s.Pending == 0
}

// checkReplayFiles compares Bronze with the recording. It reads the manifest by
// its documented field names rather than through package storage.
func checkReplayFiles(p replayPair, data string, match, telemetry []byte, fetchedAt time.Time) string {
	bronze := func(kind string) ([]byte, error) {
		return os.ReadFile(filepath.Join(data, "bronze", kind, p.shard, p.id+".json"))
	}
	for kind, want := range map[string][]byte{"matches": match, "telemetry": telemetry} {
		got, err := bronze(kind)
		if err != nil {
			return replayWrite
		}
		if !bytes.Equal(got, want) {
			return replayChecksum
		}
	}
	raw, err := bronze("manifests")
	var m struct {
		SchemaVersion   int       `json:"schema_version"`
		Shard           string    `json:"shard"`
		MatchID         string    `json:"match_id"`
		FetchedAt       time.Time `json:"fetched_at"`
		Status          string    `json:"status"`
		MatchBytes      int       `json:"match_bytes"`
		TelemetryBytes  int       `json:"telemetry_bytes"`
		MatchSHA256     string    `json:"match_sha256"`
		TelemetrySHA256 string    `json:"telemetry_sha256"`
		Verification    string    `json:"telemetry_verification"`
	}
	if err != nil || json.Unmarshal(raw, &m) != nil || m.Shard != p.shard || m.MatchID != p.id || m.Status != "complete" ||
		m.SchemaVersion != 1 || m.Verification != "asset_link" || !m.FetchedAt.Equal(fetchedAt) ||
		m.MatchBytes != len(match) || m.TelemetryBytes != len(telemetry) {
		return replayManifest
	}
	sum := func(b []byte) string {
		s := sha256.Sum256(b)
		return hex.EncodeToString(s[:])
	}
	if m.MatchSHA256 != sum(match) || m.TelemetrySHA256 != sum(telemetry) {
		return replayChecksum
	}
	return ""
}

func replayReason(err error) string {
	var e *pubg.Error
	if !errors.As(err, &e) {
		return replayOther
	}
	return replayCode(e.Stage, e.Reason)
}

func replayCode(stage, reason string) string {
	switch reason {
	case pubg.ReasonIDMismatch, pubg.ReasonShardMismatch:
		return replayMatchID
	case pubg.ReasonAssetMissing, pubg.ReasonAssetAmbiguous, pubg.ReasonAssetURLInvalid:
		return replayAsset
	case pubg.ReasonTelemetryEmpty:
		return replayEmpty
	case pubg.ReasonTooLarge:
		return replaySize
	case pubg.ReasonRedirectRefused:
		return replayRedirect
	case pubg.ReasonUnauthorized:
		return replayAuth
	case pubg.ReasonTimeout:
		return replayTimeout
	case pubg.ReasonWriteFailed:
		return replayWrite
	case pubg.ReasonInvalidJSON, pubg.ReasonInvalidSchema, pubg.ReasonNoKnownEvent,
		pubg.ReasonTruncated, pubg.ReasonCorrupt, pubg.ReasonEncoding:
		if stage == pubg.StageMatch {
			return replayMatchJSON
		}
		return replayTelemetryJSON
	}
	return replayOther
}

func zipped(t *testing.T, s string) string {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write([]byte(s)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

// TestReplayHarness runs the replay on synthetic recordings.
func TestReplayHarness(t *testing.T) {
	write := func(t *testing.T, root, rel, content string) {
		t.Helper()
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o400); err != nil {
			t.Fatal(err)
		}
	}
	type files map[string]string
	for name, tt := range map[string]struct {
		files  files
		limit  int
		reason string
	}{
		"flat":             {files{"matches/m1.json": matchFixture, "telemetry/m1.json": telemetryFixture}, 1, ""},
		"gzip":             {files{"matches/m1.json": zipped(t, matchFixture), "telemetry/m1.json": zipped(t, telemetryFixture)}, 1, ""},
		"by shard":         {files{"matches/steam/m1.json": matchFixture, "telemetry/steam/m1.json": telemetryFixture, "matches/kakao/m1.json": matchFixture, "telemetry/kakao/m1.json": telemetryFixture}, 2, ""},
		"unpaired":         {files{"matches/m1.json": matchFixture, "telemetry/m1.json": telemetryFixture, "matches/m2.json": matchFixture}, 1, ""},
		"too few pairs":    {files{"matches/m1.json": matchFixture, "telemetry/m1.json": telemetryFixture}, 2, replayOther},
		"too many pairs":   {files{"matches/a/m1.json": matchFixture, "telemetry/a/m1.json": telemetryFixture, "matches/b/m1.json": matchFixture, "telemetry/b/m1.json": telemetryFixture}, 1, replayOther},
		"no folder":        {files{}, 1, replayOther},
		"match not JSON":   {files{"matches/m1.json": "{", "telemetry/m1.json": telemetryFixture}, 1, replayMatchJSON},
		"other match ID":   {files{"matches/m2.json": matchFixture, "telemetry/m2.json": telemetryFixture}, 1, replayMatchID},
		"no asset":         {files{"matches/m1.json": strings.Replace(matchFixture, `"included"`, `"other"`, 1), "telemetry/m1.json": telemetryFixture}, 1, replayAsset},
		"empty telemetry":  {files{"matches/m1.json": matchFixture, "telemetry/m1.json": "[]"}, 1, replayEmpty},
		"telemetry is cut": {files{"matches/m1.json": matchFixture, "telemetry/m1.json": telemetryFixture[:20]}, 1, replayTelemetryJSON},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			for rel, content := range tt.files {
				write(t, root, rel, content)
			}
			verified, reason := replayAll(t, root, tt.limit)
			if reason != tt.reason || reason == "" && verified != tt.limit {
				t.Errorf("verified %d, reason %q, want reason %q", verified, reason, tt.reason)
			}
		})
	}
}

func TestReplayTransportAnswersOnlyGet(t *testing.T) {
	const url = "https://example.invalid/m1"
	r := &replayTransport{bodies: map[string][]byte{url: []byte("{}")}}
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPost} {
		req, err := http.NewRequest(method, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := r.RoundTrip(req)
		if (err == nil) != (method == http.MethodGet) {
			t.Errorf("%s: err = %v", method, err)
		}
		if err == nil {
			resp.Body.Close()
		}
	}
	if r.gets[url] != 1 || r.total != 3 {
		t.Errorf("%d GETs of %d requests, want 1 of 3", r.gets[url], r.total)
	}
}

func TestReplaySizeLimit(t *testing.T) {
	const limit = 4096
	for _, large := range []string{"match", "telemetry"} {
		for _, compressed := range []bool{false, true} {
			for size, want := range map[int]string{limit - 1: "", limit: "", limit + 1: replaySize, 100 * limit: replaySize} {
				t.Run(fmt.Sprintf("%s, gzip %v, %d bytes", large, compressed, size), func(t *testing.T) {
					root := t.TempDir()
					p := replayPair{"steam", "m1", filepath.Join(root, "match"), filepath.Join(root, "telemetry")}
					bodies := map[string]string{"match": matchFixture, "telemetry": telemetryFixture}
					bodies[large] += strings.Repeat(" ", size-len(bodies[large]))
					if compressed {
						if bodies[large] = zipped(t, bodies[large]); len(bodies[large]) >= limit {
							t.Fatal("the compressed file must be within the limit")
						}
					}
					for name, body := range bodies {
						if err := os.WriteFile(filepath.Join(root, name), []byte(body), 0o400); err != nil {
							t.Fatal(err)
						}
					}
					// The reader itself must refuse, before collect sees the body.
					if _, _, got := readRecording(filepath.Join(root, large), limit, replayOther); got != want {
						t.Errorf("readRecording: reason %q, want %q", got, want)
					}
					if got := replayOne(p, t.TempDir(), limit); got != want {
						t.Errorf("replayOne: reason %q, want %q", got, want)
					}
				})
			}
		}
	}
}

func TestReplayDetectsDamagedStorage(t *testing.T) {
	for kind, want := range map[string]string{"matches": replayChecksum, "telemetry": replayChecksum, "manifests": replayManifest} {
		t.Run(kind, func(t *testing.T) {
			root, data := t.TempDir(), t.TempDir()
			p := replayPair{"steam", "m1", filepath.Join(root, "match"), filepath.Join(root, "telemetry")}
			for path, content := range map[string]string{p.match: matchFixture, p.telemetry: telemetryFixture} {
				if err := os.WriteFile(path, []byte(content), 0o400); err != nil {
					t.Fatal(err)
				}
			}
			if reason := replayOne(p, data, pubg.DefaultMaxBodyBytes); reason != "" {
				t.Fatalf("reason %q", reason)
			}
			if err := os.WriteFile(filepath.Join(data, "bronze", kind, "steam", "m1.json"), []byte("{}"), 0o600); err != nil {
				t.Fatal(err)
			}
			if got := checkReplayFiles(p, data, []byte(matchFixture), []byte(telemetryFixture), fixedNow()); got != want {
				t.Errorf("reason %q, want %q", got, want)
			}
		})
	}
}
