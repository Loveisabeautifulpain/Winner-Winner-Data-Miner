package acceptance

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
)

/*
TASK-002 Independent QA Acceptance Suite (FR01-02, Q2, sequential collection)

Expected outcomes derived from tasks/TASK-002.md, docs/research/pubg-api.md,
docs/research/telemetry.md, docs/architecture/data-model.md, docs/testing/fixtures.md,
docs/testing/test-strategy.md (Q2), and services/collector.md:

- AC1:
  * Samples API requests target GET https://api.pubg.com/shards/{shard}/samples with
    Accept: application/vnd.api+json and Authorization: Bearer <PUBG_API_KEY>.
  * Optional UTC filter emits filter[createdAt-start] in UTC RFC3339 when provided
    and omits the query parameter when zero; non-UTC offsets normalize to UTC.
  * Samples response shardId mismatch is rejected with stage=samples, reason=shard_mismatch;
    401/403 return stage=samples, reason=unauthorized.
  * Match and telemetry requests never send Authorization, even if PUBG_API_KEY is set.
  * Snapshot mode (discover --input/--ids and collect --snapshot) requires no API key.
  * CLI discover --live rejects missing/malformed keys, mutually exclusive flags,
    out-of-window --created-at-start (<24h or >14d), and pre-existing run IDs before
    issuing any network request.

- AC2:
  * Match with a distractor asset listed before the referenced asset selects only
    the referenced asset (a1) and never fetches the distractor URL.
  * Wrong match ID (match_id_mismatch), wrong shard (shard_mismatch), missing asset
    (asset_missing), ambiguous asset URLs (asset_ambiguous), invalid asset URL
    (asset_url_invalid), invalid/null/empty/whitespace asset IDs (invalid_schema),
    and error HTTP statuses (404->unavailable, 429->rate_limited, 5xx->http_<code>)
    report distinct stage and reason values, issue 0 telemetry GETs, and write no Bronze files.
  * A failing match does not stop subsequent matches in sequential collection.

- AC3:
  * Plain JSON and gzip responses (declared via Content-Encoding: gzip or magic bytes)
    are accepted; bronze files are written to bronze/matches/{shard}/{match_id}.json
    and bronze/telemetry/{shard}/{match_id}.json with exact decompressed bytes and
    0600 permissions (Unix).
  * Truncated plain/gzip bodies, short Content-Length, corrupt gzip, unsupported or
    repeated Content-Encoding headers, empty telemetry arrays, non-array JSON, telemetry
    without any recognized PUBG event (rejecting unknown Log* prefixes such as
    [{"_T":"LogNotAnEvent"}] and [{"_T":"Log"}] while accepting mixed arrays containing
    at least one recognized event), raw invalid UTF-8 bytes (e.g. 0xff) inside
    structurally valid match or telemetry JSON (plain or gzip), and bodies exceeding
    MaxBodyBytes (plain or gzip-decompressed) are rejected with zero bronze files
    published (neither match nor telemetry), prior Bronze pairs preserved byte-for-byte,
    and no leftover temporary files.
  * Replacing an existing Bronze pair is all-or-nothing: a telemetry or match storage
    failure returns stage=storage, reason=write_failed, stops the run before subsequent
    matches, preserves exact bytes of prior Bronze files (never pairing new match with
    old telemetry), and cleans up temporary staging entries.

- AC4:
  * Samples refuses all 3xx redirects (1 request total, target never contacted).
  * Match/telemetry clients follow HTTPS redirects up to 5 hops without Authorization
    or Referer, and refuse >5 hops, HTTPS->HTTP downgrades, and credentialed URLs.
  * Synthetic API keys (including keys that are valid path components echoed as match IDs)
    and signed URL query secrets (including inside Samples responses, Match responses,
    snapshot match_id/shard/discovered_at fields, IDs files, or CLI flags) never appear
    in Go errors, CLI stdout/stderr, results.jsonl, snapshots, or Bronze files.
  * Zero real host calls occur; all network traffic uses injected mocks.

- Injection seam gap notes:
  * cmd/collector keeps its deps struct (transport, getenv, now) unexported and
    internal/pubg hardcodes apiBase = "https://api.pubg.com/shards/". Because there
    is no exported CLI flag or environment hook to inject a mock http.RoundTripper
    or loopback base URL into the compiled collector binary, full HTTP success,
    error, gzip, truncation, and redirect flows are verified through the exported
    internal/pubg APIs (NewSamplesClient, NewClient, Collect, ResultsPath) with an
    injected mock http.RoundTripper, while all offline/pre-network CLI contracts
    (flag parsing, key absence/malformation/redaction, parser and snapshot validation
    redaction on stderr, timestamp bounds, empty snapshot collection, existing results
    protection, traversal/symlink rejection) are exercised directly against the compiled
    collector binary.
  * internal/pubg keeps its filesystem fault seams (var rename = os.Rename and
    var remove = os.Remove in internal/pubg/collect.go) unexported with no exported
    filesystem hook on Collect or Options. Package acceptance therefore exercises
    deterministic, root-independent OS-level storage failures against existing and
    fresh Bronze pairs (telemetry shard directory replaced by a regular file -> ENOTDIR,
    telemetry target collision with a directory while old match exists, match target
    collision with a directory while old telemetry exists, fresh pair telemetry target
    collision, and distinct-v2 match with failing telemetry preserving both old files)
    without t.Skip or chmod 0555. Deterministic fault injection on the exact triple-fault
    sequence inside writePair/rollback (failing publish of telemetry B + failing removal
    of match B + failing restore of match A simultaneously) cannot be triggered
    deterministically from package acceptance without an exported storage injection seam
    and relies on white-box unit coverage in internal/pubg/pubg_test.go.
*/

const (
	task002FakeAPIKey       = "SYNTH-PUBG-KEY-9f8e7d6c5b4a"
	task002SignedSecret     = "SYNTH-SIGNED-QUERY-SECRET-4a3b2c1d"
	task002SamplesFixture   = `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","id":"m1"},{"type":"match","id":"m2"}]}}}}`
	task002MatchFixture     = `{"data":{"type":"match","id":"m1","attributes":{"gameMode":"squad-fpp","mapName":"Example"},"relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"other","attributes":{"URL":"https://example.invalid/wrong"}},{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/m1"}}]}`
	task002TelemetryFixture = `[{"_T":"LogPlayerTakeDamage","_D":"2026-12-01T00:00:00Z","attacker":{"teamId":1},"victim":{"teamId":2,"location":{"x":3000,"y":0,"z":0}},"damage":10,"damageTypeCategory":"Damage_Gun"}]`
)

type task002RoundTripFunc func(*http.Request) (*http.Response, error)

func (f task002RoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type task002ErrReader struct {
	data []byte
	pos  int
	err  error
}

func (r *task002ErrReader) Read(p []byte) (int, error) {
	if r.pos < len(r.data) {
		n := copy(p, r.data[r.pos:])
		r.pos += n
		return n, nil
	}
	return 0, r.err
}

func task002Response(req *http.Request, status int, body []byte, headers ...string) *http.Response {
	h := http.Header{}
	for i := 0; i+1 < len(headers); i += 2 {
		h.Add(headers[i], headers[i+1])
	}
	return &http.Response{
		StatusCode:    status,
		Header:        h,
		ContentLength: -1,
		Body:          io.NopCloser(bytes.NewReader(body)),
		Request:       req,
	}
}

func task002Gzip(t *testing.T, raw []byte) []byte {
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

func task002AssertError(t *testing.T, err error, wantStage, wantReason string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error %s:%s, got nil", wantStage, wantReason)
	}
	var pe *pubg.Error
	if !errors.As(err, &pe) {
		t.Fatalf("expected *pubg.Error (%s:%s), got %T: %v", wantStage, wantReason, err, err)
	}
	if pe.Stage != wantStage || pe.Reason != wantReason {
		t.Errorf("got error %s:%s (%v), want %s:%s", pe.Stage, pe.Reason, err, wantStage, wantReason)
	}
}

func task002DecodeResults(t *testing.T, path string) []pubg.Result {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read results %s: %v", path, err)
	}
	var out []pubg.Result
	dec := json.NewDecoder(bytes.NewReader(raw))
	for dec.More() {
		var r pubg.Result
		if err := dec.Decode(&r); err != nil {
			t.Fatalf("decode result in %s: %v", path, err)
		}
		out = append(out, r)
	}
	return out
}

func task002AssertNoTempEntries(t *testing.T, dataDir, shard string) {
	t.Helper()
	for _, kind := range []string{"matches", "telemetry"} {
		dir := filepath.Join(dataDir, "bronze", kind, shard)
		entries, err := os.ReadDir(dir)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			t.Errorf("read dir %s: %v", dir, err)
			continue
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".tmp") {
				t.Errorf("leftover temp entry %q in %s", e.Name(), dir)
			}
		}
	}
}

func task002AssertNoBronzePair(t *testing.T, dataDir, shard, matchID string) {
	t.Helper()
	for _, kind := range []string{"matches", "telemetry"} {
		p := filepath.Join(dataDir, "bronze", kind, shard, matchID+".json")
		if _, err := os.Stat(p); err == nil {
			t.Errorf("unexpected bronze file published at %s", p)
		} else if !os.IsNotExist(err) {
			t.Errorf("stat %s: unexpected error %v", p, err)
		}
	}
	task002AssertNoTempEntries(t, dataDir, shard)
}

func task002AssertBronzeFile(t *testing.T, path string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read bronze file %s: %v", path, err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("bronze file %s bytes mismatch:\ngot:  %q\nwant: %q", path, string(got), string(want))
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat bronze file %s: %v", path, err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Errorf("bronze file %s permissions = %04o, want 0600", path, perm)
		}
	}
}

func task002BrokenProxyEnv(extra ...string) []string {
	env := []string{
		"HTTP_PROXY=http://127.0.0.1:1",
		"HTTPS_PROXY=http://127.0.0.1:1",
		"ALL_PROXY=http://127.0.0.1:1",
		"NO_PROXY=",
	}
	return append(env, extra...)
}

// TestTask002AC1_SamplesRequestAuthAndOptionalUTCFilter verifies AC1:
// Expected outcomes:
//   - SamplesClient sends GET https://api.pubg.com/shards/steam/samples with
//     Accept: application/vnd.api+json and Authorization: Bearer <key>.
//   - Exactly 1 HTTP request per MatchIDs call.
//   - Zero time omits filter[createdAt-start]; UTC and non-UTC offset times both
//     serialize as UTC RFC3339 in filter[createdAt-start].
//   - Response shardId mismatch fails with stage=samples, reason=shard_mismatch;
//     matching shardId succeeds.
//   - 401 and 403 fail with stage=samples, reason=unauthorized.
//   - Raw IDs preserve duplicates and BuildRecords deduplicates preserving first occurrence.
func TestTask002AC1_SamplesRequestAuthAndOptionalUTCFilter(t *testing.T) {
	cases := []struct {
		name       string
		at         time.Time
		wantFilter string
	}{
		{
			name:       "no_filter_latest",
			at:         time.Time{},
			wantFilter: "",
		},
		{
			name:       "utc_filter",
			at:         time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC),
			wantFilter: "2026-12-20T00:00:00Z",
		},
		{
			name:       "offset_normalized_to_utc",
			at:         time.Date(2026, 12, 20, 7, 0, 0, 0, time.FixedZone("ICT", 7*3600)),
			wantFilter: "2026-12-20T00:00:00Z",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var calls int
			var gotMethod, gotBase, gotAccept, gotAuth, gotFilter string
			var hasFilter bool

			client, err := pubg.NewSamplesClient(task002FakeAPIKey, pubg.Options{
				Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					mu.Lock()
					defer mu.Unlock()
					calls++
					gotMethod = req.Method
					base := *req.URL
					base.RawQuery = ""
					gotBase = base.String()
					gotAccept = req.Header.Get("Accept")
					gotAuth = req.Header.Get("Authorization")
					q := req.URL.Query()
					hasFilter = q.Has("filter[createdAt-start]")
					gotFilter = q.Get("filter[createdAt-start]")
					return task002Response(req, http.StatusOK, []byte(task002SamplesFixture)), nil
				}),
			})
			if err != nil {
				t.Fatalf("NewSamplesClient: %v", err)
			}

			ids, err := client.MatchIDs(context.Background(), "steam", tc.at)
			if err != nil {
				t.Fatalf("MatchIDs failed: %v", err)
			}
			if calls != 1 {
				t.Errorf("request count = %d, want 1", calls)
			}
			if gotMethod != http.MethodGet {
				t.Errorf("method = %q, want GET", gotMethod)
			}
			if gotBase != "https://api.pubg.com/shards/steam/samples" {
				t.Errorf("base URL = %q, want https://api.pubg.com/shards/steam/samples", gotBase)
			}
			if gotAccept != "application/vnd.api+json" {
				t.Errorf("Accept = %q, want application/vnd.api+json", gotAccept)
			}
			if gotAuth != "Bearer "+task002FakeAPIKey {
				t.Errorf("Authorization header mismatch")
			}
			if hasFilter != (tc.wantFilter != "") || gotFilter != tc.wantFilter {
				t.Errorf("filter[createdAt-start] present=%v value=%q, want present=%v value=%q",
					hasFilter, gotFilter, tc.wantFilter != "", tc.wantFilter)
			}
			if !reflect.DeepEqual(ids, []string{"m1", "m1", "m2"}) {
				t.Errorf("raw ids = %v, want [m1 m1 m2]", ids)
			}
			recs := discovery.BuildRecords("steam", discovery.SourceSamplesAPI, ids, time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC))
			if len(recs) != 2 || recs[0].MatchID != "m1" || recs[1].MatchID != "m2" || recs[0].Source != discovery.SourceSamplesAPI {
				t.Errorf("deduped records = %+v, want m1 then m2 with source samples_api", recs)
			}
		})
	}

	t.Run("shard_match_and_mismatch", func(t *testing.T) {
		okBody := `{"data":{"type":"sample","attributes":{"shardId":"steam"},"relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}}}`
		badBody := `{"data":{"type":"sample","attributes":{"shardId":"kakao"},"relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}}}`

		cOK, err := pubg.NewSamplesClient(task002FakeAPIKey, pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task002Response(req, http.StatusOK, []byte(okBody)), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if ids, err := cOK.MatchIDs(context.Background(), "steam", time.Time{}); err != nil || !reflect.DeepEqual(ids, []string{"m1"}) {
			t.Errorf("matching shardId failed: ids=%v err=%v", ids, err)
		}

		cBad, err := pubg.NewSamplesClient(task002FakeAPIKey, pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task002Response(req, http.StatusOK, []byte(badBody)), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = cBad.MatchIDs(context.Background(), "steam", time.Time{})
		task002AssertError(t, err, pubg.StageSamples, pubg.ReasonShardMismatch)
	})

	t.Run("samples_401_403_unauthorized", func(t *testing.T) {
		for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
			c, err := pubg.NewSamplesClient(task002FakeAPIKey, pubg.Options{
				Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					return task002Response(req, status, []byte(`{"errors":[{"title":"Unauthorized"}]}`)), nil
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.MatchIDs(context.Background(), "steam", time.Time{})
			task002AssertError(t, err, pubg.StageSamples, pubg.ReasonUnauthorized)
		}
	})
}

// TestTask002AC1_AuthIsolationAndSnapshotModeNoKey verifies AC1:
// Expected outcomes:
//   - Match requests send Accept: application/vnd.api+json and NO Authorization header.
//   - Telemetry requests send NO Authorization header, even when PUBG_API_KEY is present in env.
//   - Snapshot discovery (--input and --ids) succeeds with PUBG_API_KEY unset.
func TestTask002AC1_AuthIsolationAndSnapshotModeNoKey(t *testing.T) {
	t.Run("match_and_telemetry_never_send_auth_even_with_env_key", func(t *testing.T) {
		t.Setenv("PUBG_API_KEY", task002FakeAPIKey)

		var mu sync.Mutex
		var seenURLs []string
		client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				mu.Lock()
				defer mu.Unlock()
				seenURLs = append(seenURLs, req.URL.String())
				if auth := req.Header.Get("Authorization"); auth != "" {
					t.Errorf("unexpected Authorization header on %s", req.URL.String())
				}
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/m1":
					if got := req.Header.Get("Accept"); got != "application/vnd.api+json" {
						t.Errorf("match Accept = %q, want application/vnd.api+json", got)
					}
					return task002Response(req, http.StatusOK, []byte(task002MatchFixture)), nil
				case "https://example.invalid/m1":
					return task002Response(req, http.StatusOK, []byte(task002TelemetryFixture)), nil
				default:
					t.Errorf("unexpected host/URL called: %s", req.URL.String())
					return nil, errors.New("unexpected URL")
				}
			}),
		})

		dataDir := t.TempDir()
		results, err := pubg.Collect(context.Background(), client, []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesFile, DiscoveredAt: time.Now().UTC()},
		}, dataDir, "auth-iso")
		if err != nil {
			t.Fatalf("Collect failed: %v", err)
		}
		if len(results) != 1 || results[0].Outcome != pubg.OutcomeComplete {
			t.Fatalf("results = %+v, want 1 complete", results)
		}
		wantURLs := []string{
			"https://api.pubg.com/shards/steam/matches/m1",
			"https://example.invalid/m1",
		}
		if !reflect.DeepEqual(seenURLs, wantURLs) {
			t.Errorf("requests = %v, want %v", seenURLs, wantURLs)
		}
	})

	t.Run("snapshot_discover_requires_no_api_key", func(t *testing.T) {
		tmp := t.TempDir()
		dataDir := filepath.Join(tmp, "data")
		samplesPath := writeFixtureFile(t, tmp, "samples.json", task002SamplesFixture)
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\nm2\n")

		res1 := runCollector(t, tmp, task002BrokenProxyEnv(),
			"discover", "--shard", "steam", "--input", samplesPath, "--data-dir", dataDir, "--run-id", "snap-samples",
		)
		if res1.ExitCode != 0 {
			t.Fatalf("discover --input without key failed: exit=%d stderr=%q", res1.ExitCode, res1.Stderr)
		}

		res2 := runCollector(t, tmp, task002BrokenProxyEnv(),
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "snap-ids",
		)
		if res2.ExitCode != 0 {
			t.Fatalf("discover --ids without key failed: exit=%d stderr=%q", res2.ExitCode, res2.Stderr)
		}
	})
}

// TestTask002AC2_DistractorAssetAndErrorReasons verifies AC2:
// Expected outcomes:
//   - Distractor asset ("other" -> /wrong) placed before "a1" -> /m1 is ignored;
//     only /m1 is selected and fetched (exact request count = 2).
//   - Wrong match ID, wrong shard, missing asset, ambiguous asset URLs, invalid asset
//     URL, and HTTP error responses each yield their distinct stage and reason.
//   - No telemetry request is sent and no bronze files are written when Match fails.
func TestTask002AC2_DistractorAssetAndErrorReasons(t *testing.T) {
	t.Run("distractor_asset_selects_a1_only", func(t *testing.T) {
		var mu sync.Mutex
		var requested []string
		client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				mu.Lock()
				requested = append(requested, req.URL.String())
				mu.Unlock()
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/m1":
					return task002Response(req, http.StatusOK, []byte(task002MatchFixture)), nil
				case "https://example.invalid/m1":
					return task002Response(req, http.StatusOK, []byte(task002TelemetryFixture)), nil
				case "https://example.invalid/wrong":
					t.Errorf("distractor asset URL was erroneously requested")
					return task002Response(req, http.StatusOK, []byte(task002TelemetryFixture)), nil
				default:
					t.Errorf("unexpected URL: %s", req.URL.String())
					return nil, errors.New("unexpected URL")
				}
			}),
		})

		payload, assetURL, err := client.Match(context.Background(), "steam", "m1")
		if err != nil {
			t.Fatalf("Match failed: %v", err)
		}
		if assetURL != "https://example.invalid/m1" {
			t.Fatalf("selected asset URL = %q, want https://example.invalid/m1", assetURL)
		}
		if string(payload.Body) != task002MatchFixture {
			t.Errorf("match body altered")
		}
		if _, err := client.Telemetry(context.Background(), assetURL); err != nil {
			t.Fatalf("Telemetry failed: %v", err)
		}
		wantReq := []string{
			"https://api.pubg.com/shards/steam/matches/m1",
			"https://example.invalid/m1",
		}
		if !reflect.DeepEqual(requested, wantReq) {
			t.Errorf("requests = %v, want %v", requested, wantReq)
		}
	})

	const a1Obj = `{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/m1"}}`
	replaceMatch := func(old, with string) []byte {
		if !strings.Contains(task002MatchFixture, old) {
			t.Fatalf("match fixture does not contain %q", old)
		}
		return []byte(strings.Replace(task002MatchFixture, old, with, 1))
	}

	matchErrorCases := []struct {
		name       string
		status     int
		body       []byte
		wantReason string
	}{
		{
			name:       "wrong_match_id",
			status:     http.StatusOK,
			body:       replaceMatch(`"id":"m1"`, `"id":"m999"`),
			wantReason: pubg.ReasonIDMismatch,
		},
		{
			name:       "wrong_shard",
			status:     http.StatusOK,
			body:       replaceMatch(`"mapName"`, `"shardId":"kakao","mapName"`),
			wantReason: pubg.ReasonShardMismatch,
		},
		{
			name:       "missing_relationships",
			status:     http.StatusOK,
			body:       replaceMatch(`"relationships"`, `"other"`),
			wantReason: pubg.ReasonAssetMissing,
		},
		{
			name:       "empty_asset_references",
			status:     http.StatusOK,
			body:       replaceMatch(`[{"type":"asset","id":"a1"}]`, `[]`),
			wantReason: pubg.ReasonAssetMissing,
		},
		{
			name:       "missing_included_section",
			status:     http.StatusOK,
			body:       replaceMatch(`"included"`, `"extra"`),
			wantReason: pubg.ReasonAssetMissing,
		},
		{
			name:       "referenced_asset_absent_from_included",
			status:     http.StatusOK,
			body:       replaceMatch(`[{"type":"asset","id":"a1"}]`, `[{"type":"asset","id":"missing_id"}]`),
			wantReason: pubg.ReasonAssetMissing,
		},
		{
			name:       "asset_missing_url_attribute",
			status:     http.StatusOK,
			body:       replaceMatch(a1Obj, `{"type":"asset","id":"a1","attributes":{"URL":""}}`),
			wantReason: pubg.ReasonAssetMissing,
		},
		{
			name:       "ambiguous_multiple_asset_urls",
			status:     http.StatusOK,
			body:       replaceMatch(a1Obj, a1Obj+`,{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/m1-alt"}}`),
			wantReason: pubg.ReasonAssetAmbiguous,
		},
		{
			name:       "non_https_http_asset_url",
			status:     http.StatusOK,
			body:       replaceMatch(a1Obj, `{"type":"asset","id":"a1","attributes":{"URL":"http://example.invalid/m1"}}`),
			wantReason: pubg.ReasonAssetURLInvalid,
		},
		{
			name:       "asset_url_with_userinfo",
			status:     http.StatusOK,
			body:       replaceMatch(a1Obj, `{"type":"asset","id":"a1","attributes":{"URL":"https://user:pass@example.invalid/m1"}}`),
			wantReason: pubg.ReasonAssetURLInvalid,
		},
		{
			name:       "asset_url_relative_path",
			status:     http.StatusOK,
			body:       replaceMatch(a1Obj, `{"type":"asset","id":"a1","attributes":{"URL":"/relative/m1"}}`),
			wantReason: pubg.ReasonAssetURLInvalid,
		},
		{
			name:       "jsonapi_error_object_on_200",
			status:     http.StatusOK,
			body:       []byte(`{"errors":[{"title":"bad request"}]}`),
			wantReason: pubg.ReasonInvalidSchema,
		},
		{
			name:       "http_404_unavailable",
			status:     http.StatusNotFound,
			body:       []byte(`{"errors":[{"title":"Not Found"}]}`),
			wantReason: pubg.ReasonUnavailable,
		},
		{
			name:       "http_429_rate_limited",
			status:     http.StatusTooManyRequests,
			body:       []byte(""),
			wantReason: pubg.ReasonRateLimited,
		},
		{
			name:       "http_500",
			status:     http.StatusInternalServerError,
			body:       []byte("internal error"),
			wantReason: "http_500",
		},
		{
			name:       "http_503",
			status:     http.StatusServiceUnavailable,
			body:       []byte("unavailable"),
			wantReason: "http_503",
		},
		{
			name:       "http_401_on_match_not_samples",
			status:     http.StatusUnauthorized,
			body:       []byte(""),
			wantReason: "http_401",
		},
	}

	for _, tc := range matchErrorCases {
		t.Run("match_"+tc.name, func(t *testing.T) {
			calls := 0
			client := pubg.NewClient(pubg.Options{
				Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					calls++
					return task002Response(req, tc.status, tc.body), nil
				}),
			})

			dataDir := t.TempDir()
			results, err := pubg.Collect(context.Background(), client, []discovery.Record{
				{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			}, dataDir, "ac2-"+tc.name)
			if err != nil {
				t.Fatalf("Collect returned fatal error: %v", err)
			}
			if calls != 1 {
				t.Errorf("request count = %d, want 1 (telemetry must not be fetched)", calls)
			}
			if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed || results[0].Stage != pubg.StageMatch || results[0].Reason != tc.wantReason {
				t.Errorf("results = %+v, want 1 failed match:%s", results, tc.wantReason)
			}
			task002AssertNoBronzePair(t, dataDir, "steam", "m1")
		})
	}

	t.Run("telemetry_http_error_reasons", func(t *testing.T) {
		for _, tc := range []struct {
			status     int
			wantReason string
		}{
			{http.StatusNotFound, "http_404"},
			{http.StatusTooManyRequests, pubg.ReasonRateLimited},
			{http.StatusServiceUnavailable, "http_503"},
		} {
			client := pubg.NewClient(pubg.Options{
				Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					return task002Response(req, tc.status, []byte("")), nil
				}),
			})
			_, err := client.Telemetry(context.Background(), "https://example.invalid/m1")
			task002AssertError(t, err, pubg.StageTelemetry, tc.wantReason)
		}
	})
}

// TestTask002AC3_GzipPlainTruncationEmptyAndOversize verifies AC3:
// Expected outcomes:
//   - Plain JSON and gzip responses (header or magic bytes) succeed; bronze files hold
//     exact decompressed bytes at exact bronze paths with 0600 permissions.
//   - DownloadedBytes reflects wire bytes (compressed size when gzipped).
//   - Truncated plain/gzip bodies, short Content-Length, stream unexpected EOF, corrupt
//     gzip, unsupported encoding, empty array [], non-array JSON, missing known event,
//     and oversize payloads (plain and gzip) fail with their distinct reasons and never
//     publish either bronze file.
//   - Exact MaxBodyBytes boundary succeeds; MaxBodyBytes+1 fails with body_too_large.
func TestTask002AC3_GzipPlainTruncationEmptyAndOversize(t *testing.T) {
	gzipMatch := task002Gzip(t, []byte(task002MatchFixture))
	gzipTelemetry := task002Gzip(t, []byte(task002TelemetryFixture))

	t.Run("valid_plain_and_gzip_bronze_files_exact_bytes", func(t *testing.T) {
		cases := []struct {
			name            string
			matchBytes      []byte
			matchHeaders    []string
			telBytes        []byte
			telHeaders      []string
			wantWireBytes   int64
			maxBodyOverride int64
		}{
			{
				name:          "plain_json",
				matchBytes:    []byte(task002MatchFixture),
				telBytes:      []byte(task002TelemetryFixture),
				wantWireBytes: int64(len(task002MatchFixture) + len(task002TelemetryFixture)),
			},
			{
				name:          "gzip_with_content_encoding_header",
				matchBytes:    gzipMatch,
				matchHeaders:  []string{"Content-Encoding", "gzip"},
				telBytes:      gzipTelemetry,
				telHeaders:    []string{"Content-Encoding", "gzip"},
				wantWireBytes: int64(len(gzipMatch) + len(gzipTelemetry)),
			},
			{
				name:          "gzip_detected_by_magic_bytes_without_header",
				matchBytes:    []byte(task002MatchFixture),
				telBytes:      gzipTelemetry,
				wantWireBytes: int64(len(task002MatchFixture) + len(gzipTelemetry)),
			},
			{
				name:            "plain_exact_max_body_boundary",
				matchBytes:      []byte(task002MatchFixture),
				telBytes:        []byte(task002TelemetryFixture),
				wantWireBytes:   int64(len(task002MatchFixture) + len(task002TelemetryFixture)),
				maxBodyOverride: int64(len(task002MatchFixture)),
			},
			{
				name:            "gzip_exact_decompressed_max_body_boundary",
				matchBytes:      gzipMatch,
				matchHeaders:    []string{"Content-Encoding", "gzip"},
				telBytes:        gzipTelemetry,
				telHeaders:      []string{"Content-Encoding", "gzip"},
				wantWireBytes:   int64(len(gzipMatch) + len(gzipTelemetry)),
				maxBodyOverride: int64(len(task002MatchFixture)),
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				client := pubg.NewClient(pubg.Options{
					MaxBodyBytes: tc.maxBodyOverride,
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						switch req.URL.String() {
						case "https://api.pubg.com/shards/steam/matches/m1":
							return task002Response(req, http.StatusOK, tc.matchBytes, tc.matchHeaders...), nil
						case "https://example.invalid/m1":
							return task002Response(req, http.StatusOK, tc.telBytes, tc.telHeaders...), nil
						default:
							return nil, errors.New("unexpected URL")
						}
					}),
				})

				dataDir := t.TempDir()
				results, err := pubg.Collect(context.Background(), client, []discovery.Record{
					{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesFile},
				}, dataDir, "valid-"+tc.name)
				if err != nil {
					t.Fatalf("Collect failed: %v", err)
				}
				if len(results) != 1 || results[0].Outcome != pubg.OutcomeComplete || results[0].Stage != "" || results[0].Reason != "" {
					t.Fatalf("results = %+v, want 1 complete", results)
				}
				if results[0].DownloadedBytes != tc.wantWireBytes {
					t.Errorf("DownloadedBytes = %d, want %d wire bytes", results[0].DownloadedBytes, tc.wantWireBytes)
				}
				task002AssertBronzeFile(t, filepath.Join(dataDir, "bronze", "matches", "steam", "m1.json"), []byte(task002MatchFixture))
				task002AssertBronzeFile(t, filepath.Join(dataDir, "bronze", "telemetry", "steam", "m1.json"), []byte(task002TelemetryFixture))
			})
		}
	})

	t.Run("rejected_telemetry_publishes_no_bronze_files", func(t *testing.T) {
		badCRC := append([]byte(nil), gzipTelemetry...)
		badCRC[len(badCRC)-8] ^= 0xff

		telSize := int64(len(task002TelemetryFixture))
		cases := []struct {
			name       string
			maxBody    int64
			respFn     func(req *http.Request) *http.Response
			wantReason string
		}{
			{
				name: "plain_truncated_json",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, []byte(task002TelemetryFixture[:len(task002TelemetryFixture)/2]))
				},
				wantReason: pubg.ReasonInvalidJSON,
			},
			{
				name: "plain_short_of_content_length",
				respFn: func(req *http.Request) *http.Response {
					resp := task002Response(req, http.StatusOK, []byte(task002TelemetryFixture))
					resp.ContentLength = telSize + 10
					return resp
				},
				wantReason: pubg.ReasonTruncated,
			},
			{
				name: "stream_unexpected_eof",
				respFn: func(req *http.Request) *http.Response {
					return &http.Response{
						StatusCode:    http.StatusOK,
						Header:        http.Header{},
						ContentLength: -1,
						Body:          io.NopCloser(&task002ErrReader{data: []byte(`[{"_T":"LogMatchStart"`), err: io.ErrUnexpectedEOF}),
						Request:       req,
					}
				},
				wantReason: pubg.ReasonTruncated,
			},
			{
				name: "gzip_truncated_in_stream",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, gzipTelemetry[:len(gzipTelemetry)/2], "Content-Encoding", "gzip")
				},
				wantReason: pubg.ReasonTruncated,
			},
			{
				name: "gzip_truncated_in_trailer",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, gzipTelemetry[:len(gzipTelemetry)-1], "Content-Encoding", "gzip")
				},
				wantReason: pubg.ReasonTruncated,
			},
			{
				name: "gzip_header_empty_body",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, nil, "Content-Encoding", "gzip")
				},
				wantReason: pubg.ReasonTruncated,
			},
			{
				name: "gzip_corrupt_checksum",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, badCRC, "Content-Encoding", "gzip")
				},
				wantReason: pubg.ReasonCorrupt,
			},
			{
				name: "gzip_header_with_plain_bytes",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, []byte(task002TelemetryFixture), "Content-Encoding", "gzip")
				},
				wantReason: pubg.ReasonCorrupt,
			},
			{
				name: "unsupported_encoding_br",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, []byte(task002TelemetryFixture), "Content-Encoding", "br")
				},
				wantReason: pubg.ReasonEncoding,
			},
			{
				name: "unsupported_encoding_deflate",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, []byte(task002TelemetryFixture), "Content-Encoding", "deflate")
				},
				wantReason: pubg.ReasonEncoding,
			},
			{
				name: "empty_array",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, []byte(`[]`))
				},
				wantReason: pubg.ReasonTelemetryEmpty,
			},
			{
				name: "whitespace_empty_array",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, []byte(" [ \n\t ] "))
				},
				wantReason: pubg.ReasonTelemetryEmpty,
			},
			{
				name: "json_object_instead_of_array",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, []byte(`{"_T":"LogPlayerTakeDamage"}`))
				},
				wantReason: pubg.ReasonInvalidSchema,
			},
			{
				name: "json_null_instead_of_array",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, []byte(`null`))
				},
				wantReason: pubg.ReasonInvalidSchema,
			},
			{
				name: "no_known_log_event",
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, []byte(`[{"_T":"NotLog"},{"_t":"LogPlayerTakeDamage"},{}]`))
				},
				wantReason: pubg.ReasonNoKnownEvent,
			},
			{
				name:    "plain_over_max_body_by_1",
				maxBody: telSize - 1,
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, []byte(task002TelemetryFixture))
				},
				wantReason: pubg.ReasonTooLarge,
			},
			{
				name:    "gzip_over_max_body_by_1_after_decompression",
				maxBody: telSize - 1,
				respFn: func(req *http.Request) *http.Response {
					return task002Response(req, http.StatusOK, gzipTelemetry, "Content-Encoding", "gzip")
				},
				wantReason: pubg.ReasonTooLarge,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if tc.maxBody > 0 && tc.maxBody < int64(len(task002MatchFixture)) {
					client := pubg.NewClient(pubg.Options{
						MaxBodyBytes: tc.maxBody,
						Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
							return tc.respFn(req), nil
						}),
					})
					payload, err := client.Telemetry(context.Background(), "https://example.invalid/m1")
					task002AssertError(t, err, pubg.StageTelemetry, tc.wantReason)
					if payload.Body != nil {
						t.Errorf("failed telemetry returned non-nil body (%d bytes)", len(payload.Body))
					}
					return
				}

				client := pubg.NewClient(pubg.Options{
					MaxBodyBytes: tc.maxBody,
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						switch req.URL.String() {
						case "https://api.pubg.com/shards/steam/matches/m1":
							return task002Response(req, http.StatusOK, []byte(task002MatchFixture)), nil
						case "https://example.invalid/m1":
							return tc.respFn(req), nil
						default:
							return nil, errors.New("unexpected URL")
						}
					}),
				})

				dataDir := t.TempDir()
				results, err := pubg.Collect(context.Background(), client, []discovery.Record{
					{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesFile},
				}, dataDir, "rej-"+tc.name)
				if err != nil {
					t.Fatalf("Collect fatal error: %v", err)
				}
				if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed || results[0].Stage != pubg.StageTelemetry || results[0].Reason != tc.wantReason {
					t.Errorf("results = %+v, want failed telemetry:%s", results, tc.wantReason)
				}
				task002AssertNoBronzePair(t, dataDir, "steam", "m1")
			})
		}
	})

	t.Run("oversize_match_stops_before_telemetry", func(t *testing.T) {
		calls := 0
		client := pubg.NewClient(pubg.Options{
			MaxBodyBytes: int64(len(task002MatchFixture) - 1),
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				return task002Response(req, http.StatusOK, []byte(task002MatchFixture)), nil
			}),
		})
		dataDir := t.TempDir()
		results, err := pubg.Collect(context.Background(), client, []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "oversize-match")
		if err != nil {
			t.Fatalf("Collect fatal error: %v", err)
		}
		if calls != 1 {
			t.Errorf("calls = %d, want 1", calls)
		}
		if len(results) != 1 || results[0].Stage != pubg.StageMatch || results[0].Reason != pubg.ReasonTooLarge {
			t.Errorf("results = %+v, want match:body_too_large", results)
		}
		task002AssertNoBronzePair(t, dataDir, "steam", "m1")
	})

	t.Run("failed_rerun_does_not_clobber_existing_bronze_and_valid_rerun_replaces", func(t *testing.T) {
		dataDir := t.TempDir()
		v2Telemetry := `[{"_T":"LogMatchEnd","_D":"2026-12-02T00:00:00Z"}]`

		clientV1 := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Host == "api.pubg.com" {
					return task002Response(req, http.StatusOK, []byte(task002MatchFixture)), nil
				}
				return task002Response(req, http.StatusOK, []byte(task002TelemetryFixture)), nil
			}),
		})
		if _, err := pubg.Collect(context.Background(), clientV1, []discovery.Record{{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile}}, dataDir, "run-v1"); err != nil {
			t.Fatalf("v1 collect: %v", err)
		}

		// Run 2 fails during telemetry: prior valid files must remain untouched.
		clientFail := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Host == "api.pubg.com" {
					return task002Response(req, http.StatusOK, []byte(task002MatchFixture)), nil
				}
				return task002Response(req, http.StatusOK, []byte(`[]`)), nil
			}),
		})
		resFail, err := pubg.Collect(context.Background(), clientFail, []discovery.Record{{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile}}, dataDir, "run-fail")
		if err != nil || len(resFail) != 1 || resFail[0].Reason != pubg.ReasonTelemetryEmpty {
			t.Fatalf("fail collect: err=%v results=%+v", err, resFail)
		}
		task002AssertBronzeFile(t, filepath.Join(dataDir, "bronze", "telemetry", "steam", "m1.json"), []byte(task002TelemetryFixture))

		// Run 3 succeeds with updated telemetry: bronze pair is atomically replaced.
		clientV2 := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Host == "api.pubg.com" {
					return task002Response(req, http.StatusOK, []byte(task002MatchFixture)), nil
				}
				return task002Response(req, http.StatusOK, []byte(v2Telemetry)), nil
			}),
		})
		resV2, err := pubg.Collect(context.Background(), clientV2, []discovery.Record{{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile}}, dataDir, "run-v2")
		if err != nil || len(resV2) != 1 || resV2[0].Outcome != pubg.OutcomeComplete {
			t.Fatalf("v2 collect: err=%v results=%+v", err, resV2)
		}
		task002AssertBronzeFile(t, filepath.Join(dataDir, "bronze", "telemetry", "steam", "m1.json"), []byte(v2Telemetry))
	})
}

// TestTask002AC4_RedirectsAndSecretRedaction verifies AC4:
// Expected outcomes:
//   - Samples refuses every 3xx redirect (301/302/303/307/308, cross-host, same-host,
//     relative) with stage=samples, reason=redirect_refused and exact request count = 1.
//   - Match and telemetry follow valid HTTPS redirects up to 5 hops, stripping Referer
//     and never sending Authorization, and refuse >5 hops, HTTPS->HTTP downgrades, and
//     credentialed redirect targets with reason=redirect_refused.
//   - Synthetic API keys and signed telemetry URL secrets never leak into error strings,
//     results.jsonl, or any written files.
func TestTask002AC4_RedirectsAndSecretRedaction(t *testing.T) {
	t.Run("samples_refuses_all_redirects_without_leaking_token", func(t *testing.T) {
		statuses := []int{
			http.StatusMovedPermanently,
			http.StatusFound,
			http.StatusSeeOther,
			http.StatusTemporaryRedirect,
			http.StatusPermanentRedirect,
		}
		locations := []string{
			"https://evil.invalid/steal",
			"https://api.pubg.com/shards/steam/samples-v2",
			"/relative/redirect",
		}
		for _, status := range statuses {
			for _, loc := range locations {
				calls := 0
				c, err := pubg.NewSamplesClient(task002FakeAPIKey, pubg.Options{
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						calls++
						if calls > 1 {
							t.Errorf("samples followed redirect to %s with auth=%q", req.URL.String(), req.Header.Get("Authorization"))
						}
						return task002Response(req, status, []byte("Bearer "+task002FakeAPIKey), "Location", loc), nil
					}),
				})
				if err != nil {
					t.Fatal(err)
				}
				_, err = c.MatchIDs(context.Background(), "steam", time.Time{})
				task002AssertError(t, err, pubg.StageSamples, pubg.ReasonRedirectRefused)
				if calls != 1 {
					t.Errorf("status=%d loc=%q: calls=%d, want 1", status, loc, calls)
				}
				if strings.Contains(err.Error(), task002FakeAPIKey) {
					t.Errorf("API key leaked in redirect error: %v", err)
				}
			}
		}
	})

	t.Run("telemetry_redirect_limits_https_only_and_header_sanitization", func(t *testing.T) {
		const signedURL = "https://cdn.example.invalid/m1.json?X-Amz-Signature=" + task002SignedSecret

		cases := []struct {
			name        string
			hops        int
			finalTarget string
			wantReason  string
			wantCalls   int
		}{
			{
				name:        "single_https_redirect_allowed",
				hops:        1,
				finalTarget: "https://edge.example.invalid/m1.json",
				wantReason:  "",
				wantCalls:   2,
			},
			{
				name:        "five_https_redirects_allowed_at_boundary",
				hops:        5,
				finalTarget: "https://edge.example.invalid/m1.json",
				wantReason:  "",
				wantCalls:   6,
			},
			{
				name:        "six_https_redirects_refused",
				hops:        6,
				finalTarget: "https://edge.example.invalid/m1.json",
				wantReason:  pubg.ReasonRedirectRefused,
				wantCalls:   6,
			},
			{
				name:        "https_to_http_downgrade_refused",
				hops:        1,
				finalTarget: "http://insecure.example.invalid/m1.json?sig=" + task002SignedSecret,
				wantReason:  pubg.ReasonRedirectRefused,
				wantCalls:   1,
			},
			{
				name:        "redirect_to_userinfo_url_refused",
				hops:        1,
				finalTarget: "https://user:pass@edge.example.invalid/m1.json",
				wantReason:  pubg.ReasonRedirectRefused,
				wantCalls:   1,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				calls := 0
				client := pubg.NewClient(pubg.Options{
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						calls++
						if req.Header.Get("Authorization") != "" {
							t.Errorf("hop %d leaked Authorization header", calls)
						}
						if req.Header.Get("Referer") != "" {
							t.Errorf("hop %d leaked Referer header: %q", calls, req.Header.Get("Referer"))
						}
						if req.URL.Scheme != "https" {
							t.Errorf("client contacted non-HTTPS redirect target: %s", req.URL.String())
						}
						if calls <= tc.hops {
							next := tc.finalTarget
							if calls < tc.hops {
								next = fmt.Sprintf("https://hop%d.example.invalid/m1.json", calls)
							}
							return task002Response(req, http.StatusFound, nil, "Location", next), nil
						}
						return task002Response(req, http.StatusOK, []byte(task002TelemetryFixture)), nil
					}),
				})

				payload, err := client.Telemetry(context.Background(), signedURL)
				if tc.wantReason == "" {
					if err != nil {
						t.Fatalf("expected success, got %v", err)
					}
					if string(payload.Body) != task002TelemetryFixture {
						t.Errorf("body mismatch after redirect")
					}
				} else {
					task002AssertError(t, err, pubg.StageTelemetry, tc.wantReason)
					if strings.Contains(err.Error(), task002SignedSecret) {
						t.Errorf("signed URL secret leaked in error: %v", err)
					}
				}
				if calls != tc.wantCalls {
					t.Errorf("request count = %d, want %d", calls, tc.wantCalls)
				}
			})
		}
	})

	t.Run("samples_and_telemetry_never_leak_secrets_in_errors_or_results", func(t *testing.T) {
		for _, badKey := range []string{"", " ", task002FakeAPIKey + "\n", task002FakeAPIKey + `"`} {
			if _, err := pubg.NewSamplesClient(badKey, pubg.Options{}); err == nil {
				t.Errorf("NewSamplesClient(%q) unexpectedly succeeded", badKey)
			} else if strings.Contains(err.Error(), task002FakeAPIKey) {
				t.Errorf("NewSamplesClient leaked key: %v", err)
			}
		}

		samplesFailCases := []struct {
			name   string
			fn     task002RoundTripFunc
			reason string
		}{
			{
				name: "401_body_echoes_key",
				fn: func(req *http.Request) (*http.Response, error) {
					return task002Response(req, http.StatusUnauthorized, []byte("bad token "+task002FakeAPIKey)), nil
				},
				reason: pubg.ReasonUnauthorized,
			},
			{
				name: "invalid_json_echoes_key",
				fn: func(req *http.Request) (*http.Response, error) {
					return task002Response(req, http.StatusOK, []byte("not-json "+task002FakeAPIKey)), nil
				},
				reason: pubg.ReasonInvalidJSON,
			},
			{
				name: "invalid_schema_echoes_key",
				fn: func(req *http.Request) (*http.Response, error) {
					body := `{"data":{"relationships":{"matches":{"data":[{"type":"` + task002FakeAPIKey + `","id":"m1"}]}}}}`
					return task002Response(req, http.StatusOK, []byte(body)), nil
				},
				reason: pubg.ReasonInvalidSchema,
			},
			{
				name: "transport_error_echoes_auth_header",
				fn: func(req *http.Request) (*http.Response, error) {
					return nil, errors.New("dial error with " + req.Header.Get("Authorization"))
				},
				reason: pubg.ReasonNetwork,
			},
		}

		for _, tc := range samplesFailCases {
			t.Run("samples_"+tc.name, func(t *testing.T) {
				c, err := pubg.NewSamplesClient(task002FakeAPIKey, pubg.Options{Transport: tc.fn})
				if err != nil {
					t.Fatal(err)
				}
				_, err = c.MatchIDs(context.Background(), "steam", time.Time{})
				task002AssertError(t, err, pubg.StageSamples, tc.reason)
				if strings.Contains(err.Error(), task002FakeAPIKey) {
					t.Errorf("API key leaked in error: %v", err)
				}
			})
		}

		// Collect with a signed telemetry URL that encounters a transport error echoing the full URL.
		signedMatch := strings.Replace(task002MatchFixture, "https://example.invalid/m1", "https://cdn.example.invalid/m1?X-Amz-Signature="+task002SignedSecret, 1)
		client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Host == "api.pubg.com" {
					return task002Response(req, http.StatusOK, []byte(signedMatch)), nil
				}
				return nil, errors.New("connection reset while fetching " + req.URL.String())
			}),
		})
		dataDir := t.TempDir()
		results, err := pubg.Collect(context.Background(), client, []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI},
		}, dataDir, "redact-run")
		if err != nil {
			t.Fatalf("Collect fatal error: %v", err)
		}
		if len(results) != 1 || results[0].Stage != pubg.StageTelemetry || results[0].Reason != pubg.ReasonNetwork {
			t.Fatalf("results = %+v, want telemetry:network_error", results)
		}
		rawResults, err := os.ReadFile(pubg.ResultsPath(dataDir, "redact-run"))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(rawResults), task002SignedSecret) || strings.Contains(string(rawResults), "X-Amz-Signature") {
			t.Errorf("signed telemetry URL leaked into results.jsonl: %s", string(rawResults))
		}
		task002AssertNoBronzePair(t, dataDir, "steam", "m1")
	})
}

// TestTask002AC2AC3_SequentialCollectionOrderDedupAndRerun verifies Q2 and sequential collection:
// Expected outcomes:
//   - Collect processes unique (shard, match_id) pairs strictly sequentially (max in-flight == 1).
//   - Duplicate (steam, m1) is fetched once; same match ID on a different shard (kakao, m1)
//     is fetched independently into its own shard directory.
//   - Per-match failures (404 on m2, truncated gzip on m3) are isolated and recorded in
//     results.jsonl while later matches still complete.
//   - Re-running Collect with the same runID returns ErrResultsExist, issues 0 network calls,
//     and leaves existing results.jsonl unchanged.
func TestTask002AC2AC3_SequentialCollectionOrderDedupAndRerun(t *testing.T) {
	gzipTel := task002Gzip(t, []byte(task002TelemetryFixture))

	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	var mu sync.Mutex
	var requests []string

	client := pubg.NewClient(pubg.Options{
		Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inFlight.Add(-1)

			mu.Lock()
			requests = append(requests, req.URL.String())
			mu.Unlock()

			switch req.URL.String() {
			case "https://api.pubg.com/shards/steam/matches/m1":
				return task002Response(req, http.StatusOK, []byte(task002MatchFixture)), nil
			case "https://example.invalid/m1":
				return task002Response(req, http.StatusOK, gzipTel, "Content-Encoding", "gzip"), nil
			case "https://api.pubg.com/shards/steam/matches/m2":
				return task002Response(req, http.StatusNotFound, nil), nil
			case "https://api.pubg.com/shards/steam/matches/m3":
				body := strings.ReplaceAll(task002MatchFixture, "m1", "m3")
				return task002Response(req, http.StatusOK, []byte(body)), nil
			case "https://example.invalid/m3":
				return task002Response(req, http.StatusOK, gzipTel[:len(gzipTel)/2], "Content-Encoding", "gzip"), nil
			case "https://api.pubg.com/shards/kakao/matches/m1":
				return task002Response(req, http.StatusOK, []byte(task002MatchFixture)), nil
			default:
				t.Errorf("unexpected URL: %s", req.URL.String())
				return nil, errors.New("unexpected URL")
			}
		}),
	})

	dataDir := t.TempDir()
	records := []discovery.Record{
		{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI},
		{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI}, // duplicate same shard
		{Shard: "steam", MatchID: "m2", Source: discovery.SourceSamplesAPI}, // 404 match
		{Shard: "steam", MatchID: "m3", Source: discovery.SourceSamplesAPI}, // truncated gzip telemetry
		{Shard: "kakao", MatchID: "m1", Source: discovery.SourceSamplesAPI}, // same ID, different shard
	}

	results, err := pubg.Collect(context.Background(), client, records, dataDir, "seq-run")
	if err != nil {
		t.Fatalf("Collect failed: %v", err)
	}
	if maxInFlight.Load() != 1 {
		t.Errorf("max concurrent in-flight requests = %d, want 1 (sequential)", maxInFlight.Load())
	}

	wantRequests := []string{
		"https://api.pubg.com/shards/steam/matches/m1",
		"https://example.invalid/m1",
		"https://api.pubg.com/shards/steam/matches/m2",
		"https://api.pubg.com/shards/steam/matches/m3",
		"https://example.invalid/m3",
		"https://api.pubg.com/shards/kakao/matches/m1",
		"https://example.invalid/m1",
	}
	if !reflect.DeepEqual(requests, wantRequests) {
		t.Errorf("requests:\ngot:  %v\nwant: %v", requests, wantRequests)
	}

	type summary struct {
		shard, matchID, outcome, stage, reason string
		attempts                               int
	}
	var gotSummaries []summary
	for _, r := range results {
		gotSummaries = append(gotSummaries, summary{r.Shard, r.MatchID, r.Outcome, r.Stage, r.Reason, r.Attempts})
	}
	wantSummaries := []summary{
		{"steam", "m1", pubg.OutcomeComplete, "", "", 1},
		{"steam", "m2", pubg.OutcomeFailed, pubg.StageMatch, pubg.ReasonUnavailable, 1},
		{"steam", "m3", pubg.OutcomeFailed, pubg.StageTelemetry, pubg.ReasonTruncated, 1},
		{"kakao", "m1", pubg.OutcomeComplete, "", "", 1},
	}
	if !reflect.DeepEqual(gotSummaries, wantSummaries) {
		t.Errorf("result summaries:\ngot:  %+v\nwant: %+v", gotSummaries, wantSummaries)
	}

	stored := task002DecodeResults(t, pubg.ResultsPath(dataDir, "seq-run"))
	if !reflect.DeepEqual(stored, results) {
		t.Errorf("stored results.jsonl != returned results:\nstored:   %+v\nreturned: %+v", stored, results)
	}

	for _, shard := range []string{"steam", "kakao"} {
		task002AssertBronzeFile(t, filepath.Join(dataDir, "bronze", "matches", shard, "m1.json"), []byte(task002MatchFixture))
		task002AssertBronzeFile(t, filepath.Join(dataDir, "bronze", "telemetry", shard, "m1.json"), []byte(task002TelemetryFixture))
	}
	task002AssertNoBronzePair(t, dataDir, "steam", "m2")
	task002AssertNoBronzePair(t, dataDir, "steam", "m3")

	// Rerun with same runID must fail with ErrResultsExist and issue zero network requests.
	beforeRaw, err := os.ReadFile(pubg.ResultsPath(dataDir, "seq-run"))
	if err != nil {
		t.Fatal(err)
	}
	prevCalls := len(requests)
	_, err = pubg.Collect(context.Background(), client, records, dataDir, "seq-run")
	if !errors.Is(err, pubg.ErrResultsExist) {
		t.Errorf("rerun err = %v, want ErrResultsExist", err)
	}
	if len(requests) != prevCalls {
		t.Errorf("rerun sent %d requests, want 0", len(requests)-prevCalls)
	}
	afterRaw, err := os.ReadFile(pubg.ResultsPath(dataDir, "seq-run"))
	if err != nil || !bytes.Equal(beforeRaw, afterRaw) {
		t.Errorf("existing results.jsonl changed on rejected rerun")
	}
}

// TestTask002Counterexample_DoubleEncodedGzipRejected is an independent counterexample
// verifying the "decompress exactly once" contract (docs/research/pubg-api.md):
// Expected outcomes:
//   - Double-gzipped bytes under Content-Encoding: gzip are decompressed once into raw
//     gzip bytes, which fail JSON validation (invalid_json) rather than silently
//     decompressing twice.
//   - Multi-value Content-Encoding: gzip, gzip is rejected as unsupported_encoding.
//   - Repeated Content-Encoding header lines (gzip + gzip, gzip + br) are rejected as
//     unsupported_encoding instead of honoring only the first header line.
func TestTask002Counterexample_DoubleEncodedGzipRejected(t *testing.T) {
	once := task002Gzip(t, []byte(task002TelemetryFixture))
	twice := task002Gzip(t, once)

	t.Run("nested_gzip_single_header", func(t *testing.T) {
		client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task002Response(req, http.StatusOK, twice, "Content-Encoding", "gzip"), nil
			}),
		})
		payload, err := client.Telemetry(context.Background(), "https://example.invalid/m1")
		task002AssertError(t, err, pubg.StageTelemetry, pubg.ReasonInvalidJSON)
		if payload.Body != nil {
			t.Errorf("double-gzipped payload unexpectedly returned body")
		}
	})

	t.Run("multi_encoding_header_gzip_gzip", func(t *testing.T) {
		client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task002Response(req, http.StatusOK, twice, "Content-Encoding", "gzip, gzip"), nil
			}),
		})
		payload, err := client.Telemetry(context.Background(), "https://example.invalid/m1")
		task002AssertError(t, err, pubg.StageTelemetry, pubg.ReasonEncoding)
		if payload.Body != nil {
			t.Errorf("gzip, gzip payload unexpectedly returned body")
		}
	})

	t.Run("repeated_header_lines_gzip_then_gzip", func(t *testing.T) {
		client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task002Response(req, http.StatusOK, twice, "Content-Encoding", "gzip", "Content-Encoding", "gzip"), nil
			}),
		})
		payload, err := client.Telemetry(context.Background(), "https://example.invalid/m1")
		task002AssertError(t, err, pubg.StageTelemetry, pubg.ReasonEncoding)
		if payload.Body != nil {
			t.Errorf("repeated Content-Encoding gzip/gzip unexpectedly returned body")
		}
	})

	t.Run("repeated_header_lines_gzip_then_br", func(t *testing.T) {
		client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task002Response(req, http.StatusOK, once, "Content-Encoding", "gzip", "Content-Encoding", "br"), nil
			}),
		})
		payload, err := client.Telemetry(context.Background(), "https://example.invalid/m1")
		task002AssertError(t, err, pubg.StageTelemetry, pubg.ReasonEncoding)
		if payload.Body != nil {
			t.Errorf("repeated Content-Encoding gzip/br unexpectedly returned body")
		}
	})
}

// TestTask002Counterexample_AssetTypeSpoofingAndPartialResolution is an independent
// counterexample testing JSON:API join correctness (type AND id matching):
// Expected outcomes:
//   - An included object with id="a1" and type="participant" placed before the real
//     type="asset", id="a1" must be ignored; the spoofed URL is never chosen.
//   - If only the spoofed non-asset id="a1" exists, Match fails with asset_missing.
//   - If a match references two assets [a1, a2] and only a1 is present in included,
//     Match fails with asset_missing instead of silently ignoring a2.
//   - Case sensitivity: lowercase "url" instead of "URL" in asset attributes fails with
//     asset_missing.
func TestTask002Counterexample_AssetTypeSpoofingAndPartialResolution(t *testing.T) {
	t.Run("spoofed_non_asset_same_id_before_real_asset", func(t *testing.T) {
		body := `{"data":{"type":"match","id":"m1","relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"participant","id":"a1","attributes":{"URL":"https://example.invalid/spoofed"}},{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/legit"}}]}`
		client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task002Response(req, http.StatusOK, []byte(body)), nil
			}),
		})
		_, gotURL, err := client.Match(context.Background(), "steam", "m1")
		if err != nil {
			t.Fatalf("Match failed: %v", err)
		}
		if gotURL != "https://example.invalid/legit" {
			t.Fatalf("selected URL = %q, want https://example.invalid/legit (spoofed non-asset must be ignored)", gotURL)
		}
	})

	t.Run("only_spoofed_non_asset_same_id", func(t *testing.T) {
		body := `{"data":{"type":"match","id":"m1","relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"participant","id":"a1","attributes":{"URL":"https://example.invalid/spoofed"}}]}`
		client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task002Response(req, http.StatusOK, []byte(body)), nil
			}),
		})
		_, _, err := client.Match(context.Background(), "steam", "m1")
		task002AssertError(t, err, pubg.StageMatch, pubg.ReasonAssetMissing)
	})

	t.Run("two_asset_refs_one_unresolved", func(t *testing.T) {
		body := `{"data":{"type":"match","id":"m1","relationships":{"assets":{"data":[{"type":"asset","id":"a1"},{"type":"asset","id":"a2"}]}}},"included":[{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/m1"}}]}`
		client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task002Response(req, http.StatusOK, []byte(body)), nil
			}),
		})
		_, _, err := client.Match(context.Background(), "steam", "m1")
		task002AssertError(t, err, pubg.StageMatch, pubg.ReasonAssetMissing)
	})

	t.Run("lowercase_url_attribute_rejected", func(t *testing.T) {
		body := `{"data":{"type":"match","id":"m1","relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"a1","attributes":{"url":"https://example.invalid/m1"}}]}`
		client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task002Response(req, http.StatusOK, []byte(body)), nil
			}),
		})
		_, _, err := client.Match(context.Background(), "steam", "m1")
		task002AssertError(t, err, pubg.StageMatch, pubg.ReasonAssetMissing)
	})
}

// TestTask002Counterexample_GzipDecompressionBombRejected is an independent counterexample
// verifying decompressed size enforcement:
// Expected outcomes:
//   - A tiny gzip payload (< 512 bytes on the wire) whose decompressed JSON exceeds
//     MaxBodyBytes (4096 bytes) is rejected with stage=telemetry, reason=body_too_large,
//     nil Body, and zero bronze files published.
func TestTask002Counterexample_GzipDecompressionBombRejected(t *testing.T) {
	const limit int64 = 4096
	bombRaw := []byte(`[{"_T":"LogMatchStart","pad":"` + strings.Repeat("A", 64*1024) + `"}]`)
	bombGzip := task002Gzip(t, bombRaw)
	if int64(len(bombGzip)) >= limit {
		t.Fatalf("test setup error: compressed bomb (%d bytes) not smaller than limit (%d)", len(bombGzip), limit)
	}

	client := pubg.NewClient(pubg.Options{
		MaxBodyBytes: limit,
		Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Host == "api.pubg.com" {
				return task002Response(req, http.StatusOK, []byte(task002MatchFixture)), nil
			}
			return task002Response(req, http.StatusOK, bombGzip, "Content-Encoding", "gzip"), nil
		}),
	})

	dataDir := t.TempDir()
	results, err := pubg.Collect(context.Background(), client, []discovery.Record{
		{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
	}, dataDir, "gzip-bomb")
	if err != nil {
		t.Fatalf("Collect fatal error: %v", err)
	}
	if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed || results[0].Stage != pubg.StageTelemetry || results[0].Reason != pubg.ReasonTooLarge {
		t.Errorf("results = %+v, want failed telemetry:body_too_large", results)
	}
	task002AssertNoBronzePair(t, dataDir, "steam", "m1")
}

// TestTask002Counterexample_CR00201_SamplesIDContainsAPIKeyRejected is an independent
// counterexample for CR-002-01 (AC4):
// Expected outcomes:
//   - When the synthetic API key itself satisfies discovery.ValidateComponent and Samples
//     echoes that key as an exact match ID or embeds it inside a valid match ID,
//     SamplesClient.MatchIDs rejects the response with stage=samples, reason=invalid_schema.
//   - Zero IDs are returned (so no snapshot can be created from the response).
//   - The error message never contains the synthetic API key.
//   - Valid match IDs that do not contain the key continue to succeed under the same key.
func TestTask002Counterexample_CR00201_SamplesIDContainsAPIKeyRejected(t *testing.T) {
	const synthComponentKey = "SYNTH_PUBG-Key_CR00201_9a8b7c"
	if err := discovery.ValidateComponent("match ID", synthComponentKey); err != nil {
		t.Fatalf("test setup error: synthetic key must satisfy ValidateComponent: %v", err)
	}

	rejectCases := []struct {
		name      string
		echoedID  string
		wantIndex string
	}{
		{
			name:      "exact_api_key_as_match_id",
			echoedID:  synthComponentKey,
			wantIndex: "matches.data[1]",
		},
		{
			name:      "embedded_api_key_inside_valid_match_id",
			echoedID:  "prefix_" + synthComponentKey + "_suffix",
			wantIndex: "matches.data[1]",
		},
	}

	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := discovery.ValidateComponent("match ID", tc.echoedID); err != nil {
				t.Fatalf("test setup error: echoed ID %q must satisfy ValidateComponent: %v", tc.echoedID, err)
			}
			body := fmt.Sprintf(
				`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","id":%q}]}}}}`,
				tc.echoedID,
			)
			calls := 0
			client, err := pubg.NewSamplesClient(synthComponentKey, pubg.Options{
				Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					calls++
					return task002Response(req, http.StatusOK, []byte(body)), nil
				}),
			})
			if err != nil {
				t.Fatalf("NewSamplesClient: %v", err)
			}

			dataDir := filepath.Join(t.TempDir(), "data")
			ids, err := client.MatchIDs(context.Background(), "steam", time.Time{})
			if calls != 1 {
				t.Errorf("request count = %d, want 1", calls)
			}
			task002AssertError(t, err, pubg.StageSamples, pubg.ReasonInvalidSchema)
			if len(ids) != 0 {
				t.Errorf("MatchIDs returned %d IDs on rejected response, want 0", len(ids))
			}
			if strings.Contains(err.Error(), synthComponentKey) {
				t.Errorf("API key leaked in MatchIDs error: %v", err)
			}
			if !strings.Contains(err.Error(), tc.wantIndex) {
				t.Errorf("error %q does not identify field location %q", err.Error(), tc.wantIndex)
			}
			if err == nil {
				_, _ = discovery.WriteSnapshot(dataDir, "cr00201", discovery.BuildRecords("steam", discovery.SourceSamplesAPI, ids, time.Now().UTC()))
			}
			assertNoSnapshotPublished(t, dataDir, "cr00201")
		})
	}

	t.Run("unrelated_valid_ids_still_succeed_with_component_key", func(t *testing.T) {
		client, err := pubg.NewSamplesClient(synthComponentKey, pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return task002Response(req, http.StatusOK, []byte(task002SamplesFixture)), nil
			}),
		})
		if err != nil {
			t.Fatalf("NewSamplesClient: %v", err)
		}
		ids, err := client.MatchIDs(context.Background(), "steam", time.Time{})
		if err != nil {
			t.Fatalf("MatchIDs failed for clean IDs: %v", err)
		}
		if !reflect.DeepEqual(ids, []string{"m1", "m1", "m2"}) {
			t.Errorf("ids = %v, want [m1 m1 m2]", ids)
		}
	})
}

// TestTask002Counterexample_CR00202_ParserErrorRedactsQueryAndToken is an independent
// counterexample for CR-002-02 (AC4):
// Expected outcomes:
//   - When Samples returns a type or id containing a URL with independent synthetic
//     query secrets, both SamplesClient.MatchIDs and CLI discover --input fail with a
//     safe error identifying stage/reason/field location only.
//   - Neither the synthetic API key nor the synthetic query secrets (or URL host/params)
//     appear in Go errors, CLI stdout/stderr, or results.jsonl.
//   - No snapshot or Bronze files are published on failure.
func TestTask002Counterexample_CR00202_ParserErrorRedactsQueryAndToken(t *testing.T) {
	const (
		synthToken       = "SYNTH-API-TOKEN-CR00202-ALPHA"
		synthQuerySecret = "SYNTH-QUERY-SECRET-CR00202-OMEGA"
		synthSigSecret   = "SYNTH-SIG-SECRET-CR00202-BETA"
		signedURL        = "https://cdn.example.invalid/asset?token=" + synthQuerySecret + "&sig=" + synthSigSecret
	)

	assertNoSecretLeak := func(t *testing.T, label, text string) {
		t.Helper()
		for _, secret := range []string{
			synthToken,
			synthQuerySecret,
			synthSigSecret,
			"cdn.example.invalid",
			"token=",
			"sig=",
		} {
			if strings.Contains(text, secret) {
				t.Errorf("%s leaked sensitive substring %q in: %q", label, secret, text)
			}
		}
	}

	samplesCases := []struct {
		name string
		body string
	}{
		{
			name: "type_contains_signed_query_url",
			body: fmt.Sprintf(`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":%q,"id":"m1"}]}}}}`, signedURL),
		},
		{
			name: "id_contains_signed_query_url",
			body: fmt.Sprintf(`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":%q}]}}}}`, signedURL),
		},
	}

	for _, tc := range samplesCases {
		t.Run("samples_api_"+tc.name, func(t *testing.T) {
			client, err := pubg.NewSamplesClient(synthToken, pubg.Options{
				Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					return task002Response(req, http.StatusOK, []byte(tc.body)), nil
				}),
			})
			if err != nil {
				t.Fatalf("NewSamplesClient: %v", err)
			}
			ids, err := client.MatchIDs(context.Background(), "steam", time.Time{})
			task002AssertError(t, err, pubg.StageSamples, pubg.ReasonInvalidSchema)
			if len(ids) != 0 {
				t.Errorf("returned %d IDs on parser failure, want 0", len(ids))
			}
			if !strings.Contains(err.Error(), "matches.data[0]") {
				t.Errorf("error %q missing field location matches.data[0]", err.Error())
			}
			assertNoSecretLeak(t, "MatchIDs error", err.Error())
		})

		t.Run("cli_discover_stderr_"+tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			dataDir := filepath.Join(tmp, "data")
			inputPath := writeFixtureFile(t, tmp, "bad-samples.json", tc.body)

			res := runCollector(t, tmp, task002BrokenProxyEnv("PUBG_API_KEY="+synthToken),
				"discover", "--shard", "steam", "--input", inputPath, "--data-dir", dataDir, "--run-id", "cr00202-"+tc.name,
			)
			if res.ExitCode != 1 {
				t.Errorf("exit = %d, want 1; stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
			}
			if !strings.Contains(res.Stderr, "matches.data[0]") {
				t.Errorf("stderr %q missing safe field location matches.data[0]", res.Stderr)
			}
			assertNoSecretLeak(t, "CLI stdout+stderr", res.Stdout+"\n"+res.Stderr)
			assertNoSnapshotPublished(t, dataDir, "cr00202-"+tc.name)
		})
	}

	t.Run("match_parser_errors_redact_signed_query_url", func(t *testing.T) {
		httpSignedURL := "http://cdn.example.invalid/asset?token=" + synthQuerySecret + "&sig=" + synthSigSecret
		matchCases := []struct {
			name       string
			body       string
			wantReason string
		}{
			{
				name:       "match_type_is_signed_url",
				body:       fmt.Sprintf(`{"data":{"type":%q,"id":"m1","relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/m1"}}]}`, signedURL),
				wantReason: pubg.ReasonInvalidSchema,
			},
			{
				name:       "match_id_is_signed_url",
				body:       fmt.Sprintf(`{"data":{"type":"match","id":%q,"relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/m1"}}]}`, signedURL),
				wantReason: pubg.ReasonIDMismatch,
			},
			{
				name:       "asset_url_non_https_signed_url",
				body:       fmt.Sprintf(`{"data":{"type":"match","id":"m1","relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"a1","attributes":{"URL":%q}}]}`, httpSignedURL),
				wantReason: pubg.ReasonAssetURLInvalid,
			},
		}

		for _, tc := range matchCases {
			t.Run(tc.name, func(t *testing.T) {
				calls := 0
				client := pubg.NewClient(pubg.Options{
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						calls++
						return task002Response(req, http.StatusOK, []byte(tc.body)), nil
					}),
				})
				dataDir := t.TempDir()
				results, err := pubg.Collect(context.Background(), client, []discovery.Record{
					{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI},
				}, dataDir, "cr00202-"+tc.name)
				if err != nil {
					t.Fatalf("Collect fatal error: %v", err)
				}
				if calls != 1 {
					t.Errorf("request count = %d, want 1 (telemetry must not be fetched)", calls)
				}
				if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed || results[0].Stage != pubg.StageMatch || results[0].Reason != tc.wantReason {
					t.Errorf("results = %+v, want failed match:%s", results, tc.wantReason)
				}
				rawResults, err := os.ReadFile(pubg.ResultsPath(dataDir, "cr00202-"+tc.name))
				if err != nil {
					t.Fatalf("read results.jsonl: %v", err)
				}
				assertNoSecretLeak(t, "results.jsonl", string(rawResults))
				task002AssertNoBronzePair(t, dataDir, "steam", "m1")
			})
		}
	})
}

// TestTask002Counterexample_CR00203_InvalidAssetIDNotJoined is an independent
// counterexample for CR-002-03 (AC2):
// Expected outcomes:
//   - When both data.relationships.assets.data and included contain matching null,
//     empty, whitespace-only, or missing asset IDs, the collector rejects the match
//     with stage=match, reason=invalid_schema instead of joining on "".
//   - Exact HTTP request count is 1 (0 telemetry GET requests).
//   - No Bronze match or telemetry files are written and no temp entries remain.
func TestTask002Counterexample_CR00203_InvalidAssetIDNotJoined(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{
			name: "null_id_in_ref_and_included",
			body: `{"data":{"type":"match","id":"m1","relationships":{"assets":{"data":[{"type":"asset","id":null}]}}},"included":[{"type":"asset","id":null,"attributes":{"URL":"https://example.invalid/null-id"}}]}`,
		},
		{
			name: "empty_id_in_ref_and_included",
			body: `{"data":{"type":"match","id":"m1","relationships":{"assets":{"data":[{"type":"asset","id":""}]}}},"included":[{"type":"asset","id":"","attributes":{"URL":"https://example.invalid/empty-id"}}]}`,
		},
		{
			name: "whitespace_only_id_in_ref_and_included",
			body: `{"data":{"type":"match","id":"m1","relationships":{"assets":{"data":[{"type":"asset","id":"   \t\n"}]}}},"included":[{"type":"asset","id":"   \t\n","attributes":{"URL":"https://example.invalid/ws-id"}}]}`,
		},
		{
			name: "missing_id_in_ref_and_included",
			body: `{"data":{"type":"match","id":"m1","relationships":{"assets":{"data":[{"type":"asset"}]}}},"included":[{"type":"asset","attributes":{"URL":"https://example.invalid/missing-id"}}]}`,
		},
		{
			name: "valid_a1_plus_second_null_asset_ref",
			body: `{"data":{"type":"match","id":"m1","relationships":{"assets":{"data":[{"type":"asset","id":"a1"},{"type":"asset","id":null}]}}},"included":[{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/m1"}},{"type":"asset","id":null,"attributes":{"URL":"https://example.invalid/null-id"}}]}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := pubg.NewClient(pubg.Options{
				Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					calls++
					if req.URL.String() != "https://api.pubg.com/shards/steam/matches/m1" {
						t.Errorf("unexpected telemetry/secondary request sent: %s", req.URL.String())
						return task002Response(req, http.StatusOK, []byte(task002TelemetryFixture)), nil
					}
					return task002Response(req, http.StatusOK, []byte(tc.body)), nil
				}),
			})

			dataDir := t.TempDir()
			runID := "cr00203-" + tc.name
			results, err := pubg.Collect(context.Background(), client, []discovery.Record{
				{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI},
			}, dataDir, runID)
			if err != nil {
				t.Fatalf("Collect fatal error: %v", err)
			}
			if calls != 1 {
				t.Errorf("request count = %d, want 1 (0 telemetry GETs)", calls)
			}
			if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed || results[0].Stage != pubg.StageMatch || results[0].Reason != pubg.ReasonInvalidSchema {
				t.Errorf("results = %+v, want 1 failed match:invalid_schema", results)
			}
			stored := task002DecodeResults(t, pubg.ResultsPath(dataDir, runID))
			if !reflect.DeepEqual(stored, results) {
				t.Errorf("results.jsonl mismatch:\ngot:  %+v\nwant: %+v", stored, results)
			}
			task002AssertNoBronzePair(t, dataDir, "steam", "m1")
		})
	}
}

// TestTask002Counterexample_CR00204_BronzePairConsistencyOnTelemetryWriteFailure is an
// independent, root-independent counterexample for CR-002-04 (AC3/FR02):
// Expected outcomes:
//   - Replacing an existing valid Bronze pair (oldMatch, oldTelemetry) with a distinct
//     valid new pair (newMatch, newTelemetry) when telemetry staging or publication
//     encounters a deterministic storage failure (ENOTDIR or target-is-directory, valid
//     under both root and non-root) MUST return a storage error, record stage=storage,
//     reason=write_failed in results.jsonl, stop before collecting subsequent matches,
//     preserve exact bytes of the prior Bronze file(s) without mixing newMatch with
//     oldTelemetry, and clean up temporary staging entries.
//   - Replacing an existing valid Bronze pair when distinct-v2 telemetry fails validation
//     (truncated gzip) MUST preserve exact bytes of BOTH oldMatch and oldTelemetry and
//     leave zero leftover .tmp* entries.
//   - When publishing a fresh pair fails because the telemetry target path is a
//     directory, Collect returns stage=storage, reason=write_failed, stops the run,
//     publishes no orphaned match file, and leaves zero leftover .tmp* entries.
//   - Seam gap note: internal/pubg keeps var rename = os.Rename and var remove = os.Remove
//     unexported with no exported filesystem injection seam on Collect or Options.
//     Therefore package acceptance covers all deterministic, root-independent OS-level
//     storage failures without t.Skip or chmod 0555, while the simultaneous triple-fault
//     sequence inside writePair/rollback (fail publish telemetry B + fail remove match B +
//     fail restore match A) is covered by white-box unit tests in internal/pubg/pubg_test.go.
func TestTask002Counterexample_CR00204_BronzePairConsistencyOnTelemetryWriteFailure(t *testing.T) {
	oldMatch := []byte(task002MatchFixture)
	oldTelemetry := []byte(task002TelemetryFixture)
	newMatch := []byte(strings.Replace(task002MatchFixture, `"mapName":"Example"`, `"mapName":"ExampleV2"`, 1))
	newTelemetry := []byte(`[{"_T":"LogMatchEnd","_D":"2026-12-02T00:00:00Z","characters":[]}]`)
	if bytes.Equal(oldMatch, newMatch) || bytes.Equal(oldTelemetry, newTelemetry) {
		t.Fatal("test setup error: v2 fixtures must differ in bytes from v1 fixtures")
	}

	seedV1Pair := func(t *testing.T, dataDir string) (matchPath, telPath string) {
		t.Helper()
		v1Client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Host == "api.pubg.com" {
					return task002Response(req, http.StatusOK, oldMatch), nil
				}
				return task002Response(req, http.StatusOK, oldTelemetry), nil
			}),
		})
		if _, err := pubg.Collect(context.Background(), v1Client, []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "cr00204-v1"); err != nil {
			t.Fatalf("v1 collect failed: %v", err)
		}
		matchPath = filepath.Join(dataDir, "bronze", "matches", "steam", "m1.json")
		telPath = filepath.Join(dataDir, "bronze", "telemetry", "steam", "m1.json")
		task002AssertBronzeFile(t, matchPath, oldMatch)
		task002AssertBronzeFile(t, telPath, oldTelemetry)
		return matchPath, telPath
	}

	t.Run("replace_existing_pair_telemetry_dir_replaced_by_file_preserves_old_match", func(t *testing.T) {
		parent := t.TempDir()
		dataDir := filepath.Join(parent, "data")
		telDirBackup := filepath.Join(parent, "telemetry-steam-backup")
		matchPath, telPath := seedV1Pair(t, dataDir)
		telDir := filepath.Dir(telPath)

		calls := 0
		v2Client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/m1":
					return task002Response(req, http.StatusOK, newMatch), nil
				case "https://example.invalid/m1":
					// Replace telemetry shard dir with a regular file after ensureDir has passed:
					// deterministically causes ENOTDIR during telemetry staging even as root.
					if err := os.Rename(telDir, telDirBackup); err != nil {
						t.Errorf("move telemetry dir aside: %v", err)
						return nil, err
					}
					if err := os.WriteFile(telDir, []byte("not-a-directory"), 0o600); err != nil {
						t.Errorf("replace telemetry dir with regular file: %v", err)
						return nil, err
					}
					return task002Response(req, http.StatusOK, newTelemetry), nil
				default:
					t.Errorf("unexpected request after storage failure: %s", req.URL.String())
					return nil, errors.New("unexpected request")
				}
			}),
		})

		results, collectErr := pubg.Collect(context.Background(), v2Client, []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			{Shard: "steam", MatchID: "m2", Source: discovery.SourceIDsFile},
		}, dataDir, "cr00204-v2-enotdir")

		if collectErr == nil {
			t.Fatalf("expected storage error from Collect, got nil")
		}
		if calls != 2 {
			t.Errorf("request count = %d, want 2 (m1 match + m1 telemetry only; m2 must not run)", calls)
		}
		if len(results) != 1 || results[0].Shard != "steam" || results[0].MatchID != "m1" ||
			results[0].Outcome != pubg.OutcomeFailed || results[0].Stage != pubg.StageStorage || results[0].Reason != pubg.ReasonWriteFailed {
			t.Errorf("results = %+v, want 1 failed storage:write_failed for steam/m1", results)
		}
		stored := task002DecodeResults(t, pubg.ResultsPath(dataDir, "cr00204-v2-enotdir"))
		if !reflect.DeepEqual(stored, results) {
			t.Errorf("results.jsonl mismatch:\ngot:  %+v\nwant: %+v", stored, results)
		}
		// Existing match file must retain exact v1 bytes (never overwritten by newMatch).
		task002AssertBronzeFile(t, matchPath, oldMatch)

		// Restore telemetry directory and verify both old files and zero leftover temps.
		if err := os.Remove(telDir); err != nil {
			t.Fatalf("remove blocker file %s: %v", telDir, err)
		}
		if err := os.Rename(telDirBackup, telDir); err != nil {
			t.Fatalf("restore telemetry dir: %v", err)
		}
		task002AssertBronzeFile(t, telPath, oldTelemetry)
		task002AssertNoTempEntries(t, dataDir, "steam")
	})

	t.Run("replace_existing_pair_telemetry_target_becomes_dir_preserves_old_match", func(t *testing.T) {
		parent := t.TempDir()
		dataDir := filepath.Join(parent, "data")
		telBackup := filepath.Join(parent, "old-telemetry.json")
		matchPath, telPath := seedV1Pair(t, dataDir)

		calls := 0
		v2Client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/m1":
					return task002Response(req, http.StatusOK, newMatch), nil
				case "https://example.invalid/m1":
					if err := os.Rename(telPath, telBackup); err != nil {
						t.Errorf("move old telemetry aside: %v", err)
						return nil, err
					}
					if err := os.Mkdir(telPath, 0o755); err != nil {
						t.Errorf("mkdir collision at telemetry target: %v", err)
						return nil, err
					}
					return task002Response(req, http.StatusOK, newTelemetry), nil
				default:
					t.Errorf("unexpected request after storage failure: %s", req.URL.String())
					return nil, errors.New("unexpected request")
				}
			}),
		})

		results, collectErr := pubg.Collect(context.Background(), v2Client, []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			{Shard: "steam", MatchID: "m2", Source: discovery.SourceIDsFile},
		}, dataDir, "cr00204-v2-teldir")

		if collectErr == nil {
			t.Fatalf("expected storage error from Collect, got nil")
		}
		if calls != 2 {
			t.Errorf("request count = %d, want 2 (m2 must not run after storage failure)", calls)
		}
		if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed || results[0].Stage != pubg.StageStorage || results[0].Reason != pubg.ReasonWriteFailed {
			t.Errorf("results = %+v, want 1 failed storage:write_failed", results)
		}
		stored := task002DecodeResults(t, pubg.ResultsPath(dataDir, "cr00204-v2-teldir"))
		if !reflect.DeepEqual(stored, results) {
			t.Errorf("results.jsonl mismatch:\ngot:  %+v\nwant: %+v", stored, results)
		}
		task002AssertBronzeFile(t, matchPath, oldMatch)
		task002AssertNoTempEntries(t, dataDir, "steam")

		if err := os.Remove(telPath); err != nil {
			t.Fatalf("remove telemetry collision dir: %v", err)
		}
		if err := os.Rename(telBackup, telPath); err != nil {
			t.Fatalf("restore old telemetry file: %v", err)
		}
		task002AssertBronzeFile(t, telPath, oldTelemetry)
	})

	t.Run("replace_existing_pair_match_target_becomes_dir_preserves_old_telemetry", func(t *testing.T) {
		parent := t.TempDir()
		dataDir := filepath.Join(parent, "data")
		matchBackup := filepath.Join(parent, "old-match.json")
		matchPath, telPath := seedV1Pair(t, dataDir)

		calls := 0
		v2Client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/m1":
					return task002Response(req, http.StatusOK, newMatch), nil
				case "https://example.invalid/m1":
					if err := os.Rename(matchPath, matchBackup); err != nil {
						t.Errorf("move old match aside: %v", err)
						return nil, err
					}
					if err := os.Mkdir(matchPath, 0o755); err != nil {
						t.Errorf("mkdir collision at match target: %v", err)
						return nil, err
					}
					return task002Response(req, http.StatusOK, newTelemetry), nil
				default:
					t.Errorf("unexpected request after storage failure: %s", req.URL.String())
					return nil, errors.New("unexpected request")
				}
			}),
		})

		results, collectErr := pubg.Collect(context.Background(), v2Client, []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			{Shard: "steam", MatchID: "m2", Source: discovery.SourceIDsFile},
		}, dataDir, "cr00204-v2-matchdir")

		if collectErr == nil {
			t.Fatalf("expected storage error from Collect, got nil")
		}
		if calls != 2 {
			t.Errorf("request count = %d, want 2 (m2 must not run after storage failure)", calls)
		}
		if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed || results[0].Stage != pubg.StageStorage || results[0].Reason != pubg.ReasonWriteFailed {
			t.Errorf("results = %+v, want 1 failed storage:write_failed", results)
		}
		stored := task002DecodeResults(t, pubg.ResultsPath(dataDir, "cr00204-v2-matchdir"))
		if !reflect.DeepEqual(stored, results) {
			t.Errorf("results.jsonl mismatch:\ngot:  %+v\nwant: %+v", stored, results)
		}
		task002AssertBronzeFile(t, telPath, oldTelemetry)
		task002AssertNoTempEntries(t, dataDir, "steam")

		if err := os.Remove(matchPath); err != nil {
			t.Fatalf("remove match collision dir: %v", err)
		}
		if err := os.Rename(matchBackup, matchPath); err != nil {
			t.Fatalf("restore old match file: %v", err)
		}
		task002AssertBronzeFile(t, matchPath, oldMatch)
	})

	t.Run("replace_existing_pair_distinct_v2_telemetry_failure_preserves_both_old_files", func(t *testing.T) {
		dataDir := t.TempDir()
		matchPath, telPath := seedV1Pair(t, dataDir)
		truncatedNewGzip := task002Gzip(t, newTelemetry)
		truncatedNewGzip = truncatedNewGzip[:len(truncatedNewGzip)/2]

		calls := 0
		v2Client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/m1":
					return task002Response(req, http.StatusOK, newMatch), nil
				case "https://example.invalid/m1":
					return task002Response(req, http.StatusOK, truncatedNewGzip, "Content-Encoding", "gzip"), nil
				default:
					return nil, errors.New("unexpected URL")
				}
			}),
		})

		results, err := pubg.Collect(context.Background(), v2Client, []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "cr00204-v2-trunc")
		if err != nil {
			t.Fatalf("Collect returned fatal error on per-match telemetry failure: %v", err)
		}
		if calls != 2 {
			t.Errorf("request count = %d, want 2", calls)
		}
		if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed || results[0].Stage != pubg.StageTelemetry || results[0].Reason != pubg.ReasonTruncated {
			t.Errorf("results = %+v, want 1 failed telemetry:body_truncated", results)
		}
		task002AssertBronzeFile(t, matchPath, oldMatch)
		task002AssertBronzeFile(t, telPath, oldTelemetry)
		task002AssertNoTempEntries(t, dataDir, "steam")
	})

	t.Run("fresh_pair_telemetry_target_is_directory_publishes_no_half_pair", func(t *testing.T) {
		dataDir := t.TempDir()
		telCollisionDir := filepath.Join(dataDir, "bronze", "telemetry", "steam", "m1.json")
		if err := os.MkdirAll(telCollisionDir, 0o755); err != nil {
			t.Fatalf("mkdir collision dir: %v", err)
		}

		calls := 0
		client := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/m1":
					return task002Response(req, http.StatusOK, newMatch), nil
				case "https://example.invalid/m1":
					return task002Response(req, http.StatusOK, newTelemetry), nil
				default:
					t.Errorf("unexpected request after storage failure: %s", req.URL.String())
					return nil, errors.New("unexpected request")
				}
			}),
		})

		results, collectErr := pubg.Collect(context.Background(), client, []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
			{Shard: "steam", MatchID: "m2", Source: discovery.SourceIDsFile},
		}, dataDir, "cr00204-dir")
		if collectErr == nil {
			t.Fatalf("expected storage error from Collect, got nil")
		}
		if calls != 2 {
			t.Errorf("request count = %d, want 2 (m2 must not run after storage failure)", calls)
		}
		if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed || results[0].Stage != pubg.StageStorage || results[0].Reason != pubg.ReasonWriteFailed {
			t.Errorf("results = %+v, want 1 failed storage:write_failed", results)
		}
		matchPath := filepath.Join(dataDir, "bronze", "matches", "steam", "m1.json")
		if _, err := os.Stat(matchPath); !os.IsNotExist(err) {
			t.Errorf("orphaned match file published at %s (stat err=%v)", matchPath, err)
		}
		task002AssertNoTempEntries(t, dataDir, "steam")
	})
}

// TestTask002Counterexample_CR00205_SnapshotValidationRedactsSecrets is an independent
// counterexample for CR-002-05 (AC4):
// Expected outcomes:
//   - When a synthetic snapshot contains a secret-bearing URL/query in match_id, shard,
//     discovered_at, or malformed JSON (on line 2 after a valid line 1), both
//     discovery.ParseSnapshot and CLI `collector collect --snapshot` reject the snapshot
//     naming only the line number, field name, and a safe reason.
//   - Neither the synthetic query secrets, host/query keys, raw input value, time.Parse
//     quoted value, nor PUBG_API_KEY appear in Go errors or CLI stdout/stderr.
//   - Zero transport requests are made (even though line 1 is valid) and no Bronze or
//     run files/directories are created.
//   - Unsafe shard/match_id passed directly to pubg.Collect or CLI discover --ids /
//     --shard / --run-id / --created-at-start also redact secrets and touch no network
//     or storage.
func TestTask002Counterexample_CR00205_SnapshotValidationRedactsSecrets(t *testing.T) {
	const (
		synthAPIKey      = "SYNTH-API-KEY-CR00205-KEY1"
		synthQuerySecret = "SYNTH-QUERY-SECRET-CR00205-QSEC"
		synthTokenSecret = "SYNTH-TOKEN-SECRET-CR00205-TSEC"
		secretURL        = "https://example.invalid/m1?sig=" + synthQuerySecret + "&token=" + synthTokenSecret
	)

	assertNoSecretLeak := func(t *testing.T, label, text string) {
		t.Helper()
		for _, secret := range []string{
			synthAPIKey,
			synthQuerySecret,
			synthTokenSecret,
			"example.invalid",
			"sig=",
			"token=",
			"?sig",
		} {
			if strings.Contains(text, secret) {
				t.Errorf("%s leaked sensitive substring %q in: %q", label, secret, text)
			}
		}
	}

	const validLine1 = `{"shard":"steam","match_id":"m1","source":"samples_api","discovered_at":"2026-12-25T00:00:00Z"}` + "\n"

	snapshotCases := []struct {
		name      string
		line2     string
		wantField string
	}{
		{
			name:      "match_id_contains_signed_query",
			line2:     fmt.Sprintf(`{"shard":"steam","match_id":%q,"source":"samples_api","discovered_at":"2026-12-25T00:00:00Z"}`+"\n", secretURL),
			wantField: "match_id",
		},
		{
			name:      "shard_contains_signed_query",
			line2:     fmt.Sprintf(`{"shard":%q,"match_id":"m2","source":"samples_api","discovered_at":"2026-12-25T00:00:00Z"}`+"\n", secretURL),
			wantField: "shard",
		},
		{
			name:      "discovered_at_contains_signed_query",
			line2:     fmt.Sprintf(`{"shard":"steam","match_id":"m2","source":"samples_api","discovered_at":%q}`+"\n", secretURL),
			wantField: "discovered_at",
		},
		{
			name:      "malformed_json_line_contains_signed_query",
			line2:     fmt.Sprintf(`{"shard":"steam","match_id":%q`+"\n", secretURL),
			wantField: "invalid JSON",
		},
	}

	for _, tc := range snapshotCases {
		t.Run("parse_snapshot_"+tc.name, func(t *testing.T) {
			recs, err := discovery.ParseSnapshot([]byte(validLine1 + tc.line2))
			if err == nil {
				t.Fatalf("ParseSnapshot unexpectedly accepted invalid %s", tc.name)
			}
			if len(recs) != 0 {
				t.Errorf("ParseSnapshot returned %d records on failure, want 0", len(recs))
			}
			if !strings.Contains(err.Error(), "line 2") {
				t.Errorf("error %q does not identify line 2", err.Error())
			}
			if !strings.Contains(err.Error(), tc.wantField) {
				t.Errorf("error %q does not identify %q", err.Error(), tc.wantField)
			}
			assertNoSecretLeak(t, "ParseSnapshot error", err.Error())
		})

		t.Run("cli_collect_"+tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			dataDir := filepath.Join(tmp, "data")
			snapPath := writeFixtureFile(t, tmp, "snap.jsonl", validLine1+tc.line2)

			res := runCollector(t, tmp, task002BrokenProxyEnv("PUBG_API_KEY="+synthAPIKey),
				"collect", "--snapshot", snapPath, "--data-dir", dataDir, "--run-id", "cr00205-"+tc.name,
			)
			if res.ExitCode != 1 {
				t.Errorf("exit = %d, want 1; stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
			}
			if !strings.Contains(res.Stderr, "line 2") {
				t.Errorf("stderr %q does not identify line 2", res.Stderr)
			}
			if !strings.Contains(res.Stderr, tc.wantField) {
				t.Errorf("stderr %q does not identify %q", res.Stderr, tc.wantField)
			}
			assertNoSecretLeak(t, "CLI collect stdout+stderr", res.Stdout+"\n"+res.Stderr)
			if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
				t.Errorf("dataDir created on invalid snapshot (Bronze/runs must not exist): stat err=%v", err)
			}
		})
	}

	t.Run("collect_api_pre_network_redacts_secret_in_shard_or_match_id", func(t *testing.T) {
		validRec := discovery.Record{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI}
		for _, tc := range []struct {
			name      string
			badRec    discovery.Record
			wantField string
		}{
			{
				name:      "bad_match_id_after_valid_record",
				badRec:    discovery.Record{Shard: "steam", MatchID: secretURL, Source: discovery.SourceSamplesAPI},
				wantField: "match ID",
			},
			{
				name:      "bad_shard_after_valid_record",
				badRec:    discovery.Record{Shard: secretURL, MatchID: "m2", Source: discovery.SourceSamplesAPI},
				wantField: "shard",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				calls := 0
				client := pubg.NewClient(pubg.Options{
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						calls++
						return nil, errors.New("transport must not be called")
					}),
				})
				dataDir := filepath.Join(t.TempDir(), "data")
				results, err := pubg.Collect(context.Background(), client, []discovery.Record{validRec, tc.badRec}, dataDir, "cr00205-api")
				if err == nil {
					t.Fatalf("Collect unexpectedly succeeded for %s", tc.name)
				}
				if calls != 0 {
					t.Errorf("transport called %d times, want 0", calls)
				}
				if len(results) != 0 {
					t.Errorf("Collect returned %d results, want 0", len(results))
				}
				if !strings.Contains(err.Error(), tc.wantField) {
					t.Errorf("error %q does not identify %q", err.Error(), tc.wantField)
				}
				assertNoSecretLeak(t, "Collect error", err.Error())
				if _, statErr := os.Stat(dataDir); !os.IsNotExist(statErr) {
					t.Errorf("dataDir created on rejected Collect input: stat err=%v", statErr)
				}
			})
		}
	})

	t.Run("cli_discover_ids_and_flags_redact_query_secrets", func(t *testing.T) {
		tmp := t.TempDir()
		validIDs := writeFixtureFile(t, tmp, "valid.txt", "m1\n")
		secretIDs := writeFixtureFile(t, tmp, "secret-ids.txt", "m1\n"+secretURL+"\n")

		cases := []struct {
			name     string
			args     []string
			wantExit int
			wantMsg  string
		}{
			{
				name:     "ids_file_line2_secret",
				args:     []string{"--shard", "steam", "--ids", secretIDs, "--run-id", "cr00205-ids"},
				wantExit: 1,
				wantMsg:  "line 2",
			},
			{
				name:     "shard_flag_secret",
				args:     []string{"--shard", secretURL, "--ids", validIDs, "--run-id", "cr00205-shard"},
				wantExit: 2,
				wantMsg:  "shard",
			},
			{
				name:     "run_id_flag_secret",
				args:     []string{"--shard", "steam", "--ids", validIDs, "--run-id", secretURL},
				wantExit: 2,
				wantMsg:  "run ID",
			},
			{
				name:     "created_at_start_flag_secret",
				args:     []string{"--shard", "steam", "--live", "--created-at-start", secretURL, "--run-id", "cr00205-time"},
				wantExit: 2,
				wantMsg:  "RFC 3339",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				root := t.TempDir()
				dataDir := filepath.Join(root, "data")
				args := append([]string{"discover", "--data-dir", dataDir}, tc.args...)
				res := runCollector(t, root, task002BrokenProxyEnv("PUBG_API_KEY="+synthAPIKey), args...)
				if res.ExitCode != tc.wantExit {
					t.Errorf("exit = %d, want %d; stdout=%q stderr=%q", res.ExitCode, tc.wantExit, res.Stdout, res.Stderr)
				}
				if !strings.Contains(res.Stderr, tc.wantMsg) {
					t.Errorf("stderr %q missing %q", res.Stderr, tc.wantMsg)
				}
				assertNoSecretLeak(t, "CLI discover stdout+stderr", res.Stdout+"\n"+res.Stderr)
				if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
					t.Errorf("dataDir created on failure: stat err=%v", err)
				}
			})
		}
	})
}

// TestTask002Counterexample_CR00206_UnknownLogPrefixEventsRejected is an independent
// counterexample for CR-002-06 (AC3/FR02):
// Expected outcomes:
//   - Telemetry arrays whose only _T values merely start with "Log" (specifically
//     [{"_T":"LogNotAnEvent"}] and [{"_T":"Log"}], plus case/suffix mismatches) MUST be
//     rejected with stage=telemetry, reason=telemetry_no_known_event (plain and gzip).
//   - On a fresh match, Collect records failed telemetry:telemetry_no_known_event in
//     results.jsonl, publishes zero Bronze files, and leaves zero .tmp* entries.
//   - When re-collecting an existing valid Bronze pair with a distinct v2 match and an
//     unknown Log* telemetry payload, Collect fails with telemetry:telemetry_no_known_event
//     and preserves exact bytes of BOTH prior Bronze files (old match and old telemetry).
//   - Mixed telemetry arrays containing unknown Log* events alongside at least one
//     recognized PUBG event (regardless of order) MUST be accepted, complete in Collect,
//     and publish exact decompressed bytes to Bronze.
func TestTask002Counterexample_CR00206_UnknownLogPrefixEventsRejected(t *testing.T) {
	oldMatch := []byte(task002MatchFixture)
	oldTelemetry := []byte(task002TelemetryFixture)
	newMatch := []byte(strings.Replace(task002MatchFixture, `"mapName":"Example"`, `"mapName":"ExampleV2"`, 1))

	rejectPayloads := []struct {
		name string
		raw  []byte
	}{
		{
			name: "log_not_an_event",
			raw:  []byte(`[{"_T":"LogNotAnEvent"}]`),
		},
		{
			name: "bare_log_prefix",
			raw:  []byte(`[{"_T":"Log"}]`),
		},
		{
			name: "both_unknown_log_prefixes",
			raw:  []byte(`[{"_T":"LogNotAnEvent"},{"_T":"Log"}]`),
		},
		{
			name: "known_event_wrong_case",
			raw:  []byte(`[{"_T":"logPlayerTakeDamage"}]`),
		},
		{
			name: "known_event_with_extra_suffix",
			raw:  []byte(`[{"_T":"LogPlayerTakeDamageExtra"}]`),
		},
	}

	for _, tc := range rejectPayloads {
		for _, useGzip := range []bool{false, true} {
			mode := "plain"
			if useGzip {
				mode = "gzip"
			}
			t.Run("fresh_"+tc.name+"_"+mode, func(t *testing.T) {
				wireTel := tc.raw
				var telHeaders []string
				if useGzip {
					wireTel = task002Gzip(t, tc.raw)
					telHeaders = []string{"Content-Encoding", "gzip"}
				}

				calls := 0
				client := pubg.NewClient(pubg.Options{
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						calls++
						switch req.URL.String() {
						case "https://api.pubg.com/shards/steam/matches/m1":
							return task002Response(req, http.StatusOK, oldMatch), nil
						case "https://example.invalid/m1":
							return task002Response(req, http.StatusOK, wireTel, telHeaders...), nil
						default:
							return nil, errors.New("unexpected URL")
						}
					}),
				})

				// Direct Telemetry API check: nil Body and exact stage/reason.
				payload, telErr := client.Telemetry(context.Background(), "https://example.invalid/m1")
				task002AssertError(t, telErr, pubg.StageTelemetry, pubg.ReasonNoKnownEvent)
				if payload.Body != nil {
					t.Errorf("rejected telemetry returned non-nil body (%d bytes)", len(payload.Body))
				}

				// End-to-end Collect check on fresh dataDir: no Bronze files published.
				calls = 0
				dataDir := t.TempDir()
				runID := "cr00206-fresh-" + tc.name + "-" + mode
				results, err := pubg.Collect(context.Background(), client, []discovery.Record{
					{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI},
				}, dataDir, runID)
				if err != nil {
					t.Fatalf("Collect returned fatal error: %v", err)
				}
				if calls != 2 {
					t.Errorf("request count = %d, want 2", calls)
				}
				if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed ||
					results[0].Stage != pubg.StageTelemetry || results[0].Reason != pubg.ReasonNoKnownEvent {
					t.Errorf("results = %+v, want 1 failed telemetry:telemetry_no_known_event", results)
				}
				stored := task002DecodeResults(t, pubg.ResultsPath(dataDir, runID))
				if !reflect.DeepEqual(stored, results) {
					t.Errorf("results.jsonl mismatch:\ngot:  %+v\nwant: %+v", stored, results)
				}
				task002AssertNoBronzePair(t, dataDir, "steam", "m1")
			})
		}
	}

	t.Run("existing_pair_preserved_on_unknown_log_events", func(t *testing.T) {
		for _, tc := range rejectPayloads[:2] {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				v1Client := pubg.NewClient(pubg.Options{
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						if req.URL.Host == "api.pubg.com" {
							return task002Response(req, http.StatusOK, oldMatch), nil
						}
						return task002Response(req, http.StatusOK, oldTelemetry), nil
					}),
				})
				if _, err := pubg.Collect(context.Background(), v1Client, []discovery.Record{
					{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
				}, dataDir, "cr00206-seed"); err != nil {
					t.Fatalf("seed v1 collect: %v", err)
				}

				matchPath := filepath.Join(dataDir, "bronze", "matches", "steam", "m1.json")
				telPath := filepath.Join(dataDir, "bronze", "telemetry", "steam", "m1.json")
				task002AssertBronzeFile(t, matchPath, oldMatch)
				task002AssertBronzeFile(t, telPath, oldTelemetry)

				// Re-collect with distinct valid v2 match + invalid unknown Log* telemetry.
				badClient := pubg.NewClient(pubg.Options{
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						if req.URL.Host == "api.pubg.com" {
							return task002Response(req, http.StatusOK, newMatch), nil
						}
						return task002Response(req, http.StatusOK, tc.raw), nil
					}),
				})
				results, err := pubg.Collect(context.Background(), badClient, []discovery.Record{
					{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
				}, dataDir, "cr00206-rerun-"+tc.name)
				if err != nil {
					t.Fatalf("rerun Collect fatal error: %v", err)
				}
				if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed ||
					results[0].Stage != pubg.StageTelemetry || results[0].Reason != pubg.ReasonNoKnownEvent {
					t.Errorf("results = %+v, want 1 failed telemetry:telemetry_no_known_event", results)
				}
				// Both prior Bronze files must retain exact v1 bytes.
				task002AssertBronzeFile(t, matchPath, oldMatch)
				task002AssertBronzeFile(t, telPath, oldTelemetry)
				task002AssertNoTempEntries(t, dataDir, "steam")
			})
		}
	})

	t.Run("mixed_array_with_unknown_and_known_event_accepted", func(t *testing.T) {
		mixedCases := []struct {
			name string
			raw  []byte
		}{
			{
				name: "unknown_before_known_damage",
				raw:  []byte(`[{"_T":"LogNotAnEvent","extra":1},{"_T":"Log"},{"_T":"LogPlayerTakeDamage","_D":"2026-12-01T00:00:00Z","attacker":{"teamId":1},"victim":{"teamId":2,"location":{"x":3000,"y":0,"z":0}},"damage":10,"damageTypeCategory":"Damage_Gun"}]`),
			},
			{
				name: "known_match_start_before_unknown",
				raw:  []byte(`[{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"},{"_T":"LogNotAnEvent"}]`),
			},
			{
				name: "unknown_between_non_log_and_known_phase_change",
				raw:  []byte(`[{"_T":"CustomVendorEvent"},{"_T":"LogNotAnEvent"},{"_T":"LogPhaseChange","_D":"2026-12-01T00:05:00Z","phase":2}]`),
			},
		}

		for _, tc := range mixedCases {
			t.Run(tc.name, func(t *testing.T) {
				gz := task002Gzip(t, tc.raw)
				client := pubg.NewClient(pubg.Options{
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						if req.URL.Host == "api.pubg.com" {
							return task002Response(req, http.StatusOK, oldMatch), nil
						}
						return task002Response(req, http.StatusOK, gz, "Content-Encoding", "gzip"), nil
					}),
				})
				dataDir := t.TempDir()
				results, err := pubg.Collect(context.Background(), client, []discovery.Record{
					{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI},
				}, dataDir, "cr00206-mixed-"+tc.name)
				if err != nil {
					t.Fatalf("Collect failed for valid mixed telemetry: %v", err)
				}
				if len(results) != 1 || results[0].Outcome != pubg.OutcomeComplete || results[0].Stage != "" || results[0].Reason != "" {
					t.Fatalf("results = %+v, want 1 complete", results)
				}
				task002AssertBronzeFile(t, filepath.Join(dataDir, "bronze", "matches", "steam", "m1.json"), oldMatch)
				task002AssertBronzeFile(t, filepath.Join(dataDir, "bronze", "telemetry", "steam", "m1.json"), tc.raw)
			})
		}
	})
}

// TestTask002Counterexample_CR00207_InvalidUTF8ByteInJSONRejected is an independent
// counterexample for CR-002-07 (AC3/FR02):
// Expected outcomes:
//   - Structurally valid JSON containing raw invalid UTF-8 byte 0xff inside a secondary
//     string field (which encoding/json.Valid alone accepts) MUST be rejected with
//     reason=invalid_json for BOTH match (stage=match) and telemetry (stage=telemetry),
//     in BOTH plain JSON and gzip (Content-Encoding: gzip and magic-byte gzip).
//   - On invalid match JSON, exact request count is 1 (0 telemetry GETs) and nil Body.
//   - On invalid telemetry JSON, exact request count is 2 and nil Body.
//   - No Bronze files are published for a fresh match and no leftover .tmp* entries remain.
//   - When re-collecting an existing valid Bronze pair, neither invalid match nor invalid
//     telemetry (plain or gzip) alters the exact bytes of the prior Bronze match or
//     telemetry files.
//   - Control: valid multi-byte UTF-8 characters in secondary string fields of both match
//     and telemetry (plain and gzip) continue to succeed and preserve exact UTF-8 bytes.
func TestTask002Counterexample_CR00207_InvalidUTF8ByteInJSONRejected(t *testing.T) {
	oldMatch := []byte(task002MatchFixture)
	oldTelemetry := []byte(task002TelemetryFixture)
	newValidMatch := []byte(strings.Replace(task002MatchFixture, `"mapName":"Example"`, `"mapName":"ExampleV2"`, 1))

	badUTF8Match := []byte(strings.Replace(task002MatchFixture, `"mapName":"Example"`, "\"mapName\":\"Example\xff\"", 1))
	badUTF8Telemetry := []byte(strings.Replace(task002TelemetryFixture, `"Damage_Gun"`, "\"Damage_Gun\",\"note\":\"bad\xffutf8\"", 1))

	// Sanity check: both payloads pass json.Valid alone but fail utf8.Valid.
	for _, pair := range []struct {
		label string
		raw   []byte
	}{
		{"match", badUTF8Match},
		{"telemetry", badUTF8Telemetry},
	} {
		if !json.Valid(pair.raw) {
			t.Fatalf("test setup error: %s fixture must be structurally valid for json.Valid", pair.label)
		}
		if utf8.Valid(pair.raw) {
			t.Fatalf("test setup error: %s fixture must contain invalid UTF-8", pair.label)
		}
	}

	wireEncodings := []struct {
		name   string
		encode func(*testing.T, []byte) ([]byte, []string)
	}{
		{
			name: "plain",
			encode: func(t *testing.T, raw []byte) ([]byte, []string) {
				return raw, nil
			},
		},
		{
			name: "gzip_header",
			encode: func(t *testing.T, raw []byte) ([]byte, []string) {
				return task002Gzip(t, raw), []string{"Content-Encoding", "gzip"}
			},
		},
		{
			name: "gzip_magic",
			encode: func(t *testing.T, raw []byte) ([]byte, []string) {
				return task002Gzip(t, raw), nil
			},
		},
	}

	seedV1 := func(t *testing.T, dataDir string) (string, string) {
		t.Helper()
		seedClient := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Host == "api.pubg.com" {
					return task002Response(req, http.StatusOK, oldMatch), nil
				}
				return task002Response(req, http.StatusOK, oldTelemetry), nil
			}),
		})
		if _, err := pubg.Collect(context.Background(), seedClient, []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "cr00207-seed"); err != nil {
			t.Fatalf("seed v1 collect: %v", err)
		}
		matchPath := filepath.Join(dataDir, "bronze", "matches", "steam", "m1.json")
		telPath := filepath.Join(dataDir, "bronze", "telemetry", "steam", "m1.json")
		task002AssertBronzeFile(t, matchPath, oldMatch)
		task002AssertBronzeFile(t, telPath, oldTelemetry)
		return matchPath, telPath
	}

	for _, enc := range wireEncodings {
		t.Run("match_invalid_utf8_"+enc.name, func(t *testing.T) {
			wireMatch, matchHeaders := enc.encode(t, badUTF8Match)
			calls := 0
			client := pubg.NewClient(pubg.Options{
				Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					calls++
					if req.URL.String() != "https://api.pubg.com/shards/steam/matches/m1" {
						t.Errorf("unexpected telemetry fetch after invalid match UTF-8: %s", req.URL.String())
						return nil, errors.New("unexpected URL")
					}
					return task002Response(req, http.StatusOK, wireMatch, matchHeaders...), nil
				}),
			})

			// Direct Match API check.
			payload, assetURL, matchErr := client.Match(context.Background(), "steam", "m1")
			task002AssertError(t, matchErr, pubg.StageMatch, pubg.ReasonInvalidJSON)
			if payload.Body != nil || assetURL != "" {
				t.Errorf("rejected Match returned body=%d bytes assetURL=%q, want nil and empty", len(payload.Body), assetURL)
			}

			// Fresh Collect check: 1 request, failed match:invalid_json, no Bronze files.
			calls = 0
			freshDir := t.TempDir()
			freshRun := "cr00207-fresh-match-" + enc.name
			results, err := pubg.Collect(context.Background(), client, []discovery.Record{
				{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI},
			}, freshDir, freshRun)
			if err != nil {
				t.Fatalf("Collect fatal error: %v", err)
			}
			if calls != 1 {
				t.Errorf("request count = %d, want 1 (0 telemetry GETs)", calls)
			}
			if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed ||
				results[0].Stage != pubg.StageMatch || results[0].Reason != pubg.ReasonInvalidJSON {
				t.Errorf("results = %+v, want 1 failed match:invalid_json", results)
			}
			stored := task002DecodeResults(t, pubg.ResultsPath(freshDir, freshRun))
			if !reflect.DeepEqual(stored, results) {
				t.Errorf("results.jsonl mismatch:\ngot:  %+v\nwant: %+v", stored, results)
			}
			task002AssertNoBronzePair(t, freshDir, "steam", "m1")

			// Existing pair preservation check.
			calls = 0
			existingDir := t.TempDir()
			matchPath, telPath := seedV1(t, existingDir)
			results2, err := pubg.Collect(context.Background(), client, []discovery.Record{
				{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI},
			}, existingDir, "cr00207-keep-match-"+enc.name)
			if err != nil {
				t.Fatalf("rerun Collect fatal error: %v", err)
			}
			if calls != 1 {
				t.Errorf("rerun request count = %d, want 1", calls)
			}
			if len(results2) != 1 || results2[0].Outcome != pubg.OutcomeFailed ||
				results2[0].Stage != pubg.StageMatch || results2[0].Reason != pubg.ReasonInvalidJSON {
				t.Errorf("rerun results = %+v, want 1 failed match:invalid_json", results2)
			}
			task002AssertBronzeFile(t, matchPath, oldMatch)
			task002AssertBronzeFile(t, telPath, oldTelemetry)
			task002AssertNoTempEntries(t, existingDir, "steam")
		})

		t.Run("telemetry_invalid_utf8_"+enc.name, func(t *testing.T) {
			wireTel, telHeaders := enc.encode(t, badUTF8Telemetry)
			calls := 0
			client := pubg.NewClient(pubg.Options{
				Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					calls++
					switch req.URL.String() {
					case "https://api.pubg.com/shards/steam/matches/m1":
						return task002Response(req, http.StatusOK, newValidMatch), nil
					case "https://example.invalid/m1":
						return task002Response(req, http.StatusOK, wireTel, telHeaders...), nil
					default:
						return nil, errors.New("unexpected URL")
					}
				}),
			})

			// Direct Telemetry API check.
			payload, telErr := client.Telemetry(context.Background(), "https://example.invalid/m1")
			task002AssertError(t, telErr, pubg.StageTelemetry, pubg.ReasonInvalidJSON)
			if payload.Body != nil {
				t.Errorf("rejected Telemetry returned non-nil body (%d bytes)", len(payload.Body))
			}

			// Fresh Collect check: 2 requests, failed telemetry:invalid_json, no Bronze files.
			calls = 0
			freshDir := t.TempDir()
			freshRun := "cr00207-fresh-tel-" + enc.name
			results, err := pubg.Collect(context.Background(), client, []discovery.Record{
				{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI},
			}, freshDir, freshRun)
			if err != nil {
				t.Fatalf("Collect fatal error: %v", err)
			}
			if calls != 2 {
				t.Errorf("request count = %d, want 2", calls)
			}
			if len(results) != 1 || results[0].Outcome != pubg.OutcomeFailed ||
				results[0].Stage != pubg.StageTelemetry || results[0].Reason != pubg.ReasonInvalidJSON {
				t.Errorf("results = %+v, want 1 failed telemetry:invalid_json", results)
			}
			stored := task002DecodeResults(t, pubg.ResultsPath(freshDir, freshRun))
			if !reflect.DeepEqual(stored, results) {
				t.Errorf("results.jsonl mismatch:\ngot:  %+v\nwant: %+v", stored, results)
			}
			task002AssertNoBronzePair(t, freshDir, "steam", "m1")

			// Existing pair preservation check (even when match v2 differs from v1).
			calls = 0
			existingDir := t.TempDir()
			matchPath, telPath := seedV1(t, existingDir)
			results2, err := pubg.Collect(context.Background(), client, []discovery.Record{
				{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI},
			}, existingDir, "cr00207-keep-tel-"+enc.name)
			if err != nil {
				t.Fatalf("rerun Collect fatal error: %v", err)
			}
			if calls != 2 {
				t.Errorf("rerun request count = %d, want 2", calls)
			}
			if len(results2) != 1 || results2[0].Outcome != pubg.OutcomeFailed ||
				results2[0].Stage != pubg.StageTelemetry || results2[0].Reason != pubg.ReasonInvalidJSON {
				t.Errorf("rerun results = %+v, want 1 failed telemetry:invalid_json", results2)
			}
			task002AssertBronzeFile(t, matchPath, oldMatch)
			task002AssertBronzeFile(t, telPath, oldTelemetry)
			task002AssertNoTempEntries(t, existingDir, "steam")
		})
	}

	t.Run("valid_multibyte_utf8_control_accepted", func(t *testing.T) {
		utf8Match := []byte(strings.Replace(task002MatchFixture, `"mapName":"Example"`, `"mapName":"Erangel-hợp-lệ"`, 1))
		utf8Telemetry := []byte(strings.Replace(task002TelemetryFixture, `"Damage_Gun"`, `"Damage_Gun","note":"dữ liệu hợp lệ"`, 1))
		if !utf8.Valid(utf8Match) || !utf8.Valid(utf8Telemetry) {
			t.Fatal("test setup error: control fixtures must be valid UTF-8")
		}

		for _, enc := range wireEncodings[:2] {
			t.Run(enc.name, func(t *testing.T) {
				wireMatch, matchHeaders := enc.encode(t, utf8Match)
				wireTel, telHeaders := enc.encode(t, utf8Telemetry)
				client := pubg.NewClient(pubg.Options{
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						if req.URL.Host == "api.pubg.com" {
							return task002Response(req, http.StatusOK, wireMatch, matchHeaders...), nil
						}
						return task002Response(req, http.StatusOK, wireTel, telHeaders...), nil
					}),
				})
				dataDir := t.TempDir()
				results, err := pubg.Collect(context.Background(), client, []discovery.Record{
					{Shard: "steam", MatchID: "m1", Source: discovery.SourceSamplesAPI},
				}, dataDir, "cr00207-valid-utf8-"+enc.name)
				if err != nil {
					t.Fatalf("Collect failed for valid UTF-8: %v", err)
				}
				if len(results) != 1 || results[0].Outcome != pubg.OutcomeComplete {
					t.Fatalf("results = %+v, want 1 complete", results)
				}
				task002AssertBronzeFile(t, filepath.Join(dataDir, "bronze", "matches", "steam", "m1.json"), utf8Match)
				task002AssertBronzeFile(t, filepath.Join(dataDir, "bronze", "telemetry", "steam", "m1.json"), utf8Telemetry)
			})
		}
	})
}

// TestTask002Counterexample_SafetyTraversalSymlinkTimeoutAndCancel verifies path safety,
// symlink refusal, timeout, and cancellation invariants:
// Expected outcomes:
//   - Unsafe runID, shard, or matchID in Collect fail before issuing any HTTP request
//     and create no files.
//   - Symlinks inside dataDir (bronze, bronze/telemetry, bronze/matches/steam, runs,
//     runs/sym-run) are deterministically created and rejected before any HTTP request
//     and never write into the symlink target (no t.Skip).
//   - Timeout reports stage=telemetry, reason=timeout (wrapping DeadlineExceeded);
//     canceled context reports stage=telemetry, reason=canceled (wrapping Canceled) and
//     Collect leaves no result entry for the canceled match.
func TestTask002Counterexample_SafetyTraversalSymlinkTimeoutAndCancel(t *testing.T) {
	t.Run("unsafe_components_rejected_before_network", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			runID string
			rec   discovery.Record
		}{
			{"unsafe_run_id", "../escape", discovery.Record{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile}},
			{"unsafe_shard", "demo", discovery.Record{Shard: "../steam", MatchID: "m1", Source: discovery.SourceIDsFile}},
			{"unsafe_match_id", "demo", discovery.Record{Shard: "steam", MatchID: "../m1", Source: discovery.SourceIDsFile}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				calls := 0
				client := pubg.NewClient(pubg.Options{
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						calls++
						return nil, errors.New("should not be called")
					}),
				})
				dataDir := filepath.Join(t.TempDir(), "data")
				if _, err := pubg.Collect(context.Background(), client, []discovery.Record{tc.rec}, dataDir, tc.runID); err == nil {
					t.Errorf("expected error for %s, got nil", tc.name)
				}
				if calls != 0 {
					t.Errorf("sent %d requests, want 0", calls)
				}
				if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
					t.Errorf("dataDir created on unsafe input: %v", err)
				}
			})
		}
	})

	t.Run("symlinks_inside_data_dir_rejected", func(t *testing.T) {
		for _, rel := range []string{"bronze", "bronze/telemetry", "bronze/matches/steam", "runs", "runs/sym-run"} {
			t.Run(strings.ReplaceAll(rel, "/", "_"), func(t *testing.T) {
				dataDir := t.TempDir()
				outside := t.TempDir()
				linkPath := filepath.Join(dataDir, filepath.FromSlash(rel))
				if err := os.MkdirAll(filepath.Dir(linkPath), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, linkPath); err != nil {
					t.Fatalf("create symlink %s -> %s: %v", linkPath, outside, err)
				}
				calls := 0
				client := pubg.NewClient(pubg.Options{
					Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						calls++
						return nil, errors.New("should not be called")
					}),
				})
				if _, err := pubg.Collect(context.Background(), client, []discovery.Record{
					{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
				}, dataDir, "sym-run"); err == nil {
					t.Errorf("expected symlink rejection for %s", rel)
				}
				if calls != 0 {
					t.Errorf("sent %d requests, want 0", calls)
				}
				if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
					t.Errorf("outside target modified: entries=%v err=%v", entries, err)
				}
			})
		}
	})

	t.Run("timeout_and_context_cancel", func(t *testing.T) {
		blocking := task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			<-req.Context().Done()
			return nil, req.Context().Err()
		})

		_, err := pubg.NewClient(pubg.Options{Transport: blocking, Timeout: 5 * time.Millisecond}).
			Telemetry(context.Background(), "https://example.invalid/m1")
		task002AssertError(t, err, pubg.StageTelemetry, pubg.ReasonTimeout)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("timeout error does not wrap context.DeadlineExceeded: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = pubg.NewClient(pubg.Options{Transport: blocking}).Telemetry(ctx, "https://example.invalid/m1")
		task002AssertError(t, err, pubg.StageTelemetry, pubg.ReasonCanceled)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("cancel error does not wrap context.Canceled: %v", err)
		}

		// Collect with mid-flight cancel leaves no result line for the interrupted match.
		ctx2, cancel2 := context.WithCancel(context.Background())
		defer cancel2()
		dataDir := t.TempDir()
		cancelClient := pubg.NewClient(pubg.Options{
			Transport: task002RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				cancel2()
				return nil, req.Context().Err()
			}),
		})
		results, err := pubg.Collect(ctx2, cancelClient, []discovery.Record{
			{Shard: "steam", MatchID: "m1", Source: discovery.SourceIDsFile},
		}, dataDir, "cancel-run")
		if !errors.Is(err, context.Canceled) || len(results) != 0 {
			t.Errorf("canceled Collect: err=%v results=%+v, want context.Canceled and 0 results", err, results)
		}
		if stored := task002DecodeResults(t, pubg.ResultsPath(dataDir, "cancel-run")); len(stored) != 0 {
			t.Errorf("canceled Collect wrote results: %+v", stored)
		}
	})
}

// TestTask002CLI_DiscoverLivePreNetworkAndRedaction exercises the compiled collector
// binary for discover --live pre-network validation and secret redaction (AC1 & AC4):
// Expected outcomes:
//   - Missing PUBG_API_KEY fails with exit 1 and writes nothing.
//   - Malformed PUBG_API_KEY fails with exit 1 and never leaks the key to stdout/stderr.
//   - --live combined with --input or --ids, --live=false, --created-at-start without
//     --live, malformed/empty --created-at-start, and out-of-range (<24h or >14d)
//     timestamps fail with exit 2 and write nothing.
//   - Valid UTC and +07:00 --created-at-start timestamps pass CLI validation (reaching
//     the missing-key exit 1 check without hitting the network).
//   - Existing run ID is rejected with exit 1 before any network request and never leaks
//     PUBG_API_KEY.
func TestTask002CLI_DiscoverLivePreNetworkAndRedaction(t *testing.T) {
	tmp := t.TempDir()
	dummyInput := writeFixtureFile(t, tmp, "dummy.json", task002SamplesFixture)
	dummyIDs := writeFixtureFile(t, tmp, "dummy.txt", "m1\n")

	nowUTC := time.Now().UTC()
	tooRecent := nowUTC.Add(-23 * time.Hour).Format(time.RFC3339)
	tooOld := nowUTC.Add(-(14*24 + 2) * time.Hour).Format(time.RFC3339)
	validUTC := nowUTC.Add(-48 * time.Hour).Format(time.RFC3339)
	validOffset := nowUTC.In(time.FixedZone("ICT", 7*3600)).Add(-72 * time.Hour).Format(time.RFC3339)

	cases := []struct {
		name     string
		env      []string
		args     []string
		wantExit int
		wantMsg  string
	}{
		{
			name:     "missing_api_key",
			env:      task002BrokenProxyEnv(),
			args:     []string{"--live"},
			wantExit: 1,
			wantMsg:  "PUBG_API_KEY",
		},
		{
			name:     "malformed_api_key_with_newline",
			env:      task002BrokenProxyEnv("PUBG_API_KEY=" + task002FakeAPIKey + "\n"),
			args:     []string{"--live"},
			wantExit: 1,
			wantMsg:  "PUBG_API_KEY",
		},
		{
			name:     "live_and_input_mutually_exclusive",
			env:      task002BrokenProxyEnv("PUBG_API_KEY=" + task002FakeAPIKey),
			args:     []string{"--live", "--input", dummyInput},
			wantExit: 2,
			wantMsg:  "mutually exclusive",
		},
		{
			name:     "live_and_ids_mutually_exclusive",
			env:      task002BrokenProxyEnv("PUBG_API_KEY=" + task002FakeAPIKey),
			args:     []string{"--live", "--ids", dummyIDs},
			wantExit: 2,
			wantMsg:  "mutually exclusive",
		},
		{
			name:     "live_false_rejected",
			env:      task002BrokenProxyEnv("PUBG_API_KEY=" + task002FakeAPIKey),
			args:     []string{"--live=false"},
			wantExit: 2,
			wantMsg:  "exactly one",
		},
		{
			name:     "created_at_start_without_live",
			env:      task002BrokenProxyEnv(),
			args:     []string{"--ids", dummyIDs, "--created-at-start", validUTC},
			wantExit: 2,
			wantMsg:  "requires --live",
		},
		{
			name:     "created_at_start_empty",
			env:      task002BrokenProxyEnv(),
			args:     []string{"--live", "--created-at-start="},
			wantExit: 2,
			wantMsg:  "RFC 3339",
		},
		{
			name:     "created_at_start_malformed",
			env:      task002BrokenProxyEnv(),
			args:     []string{"--live", "--created-at-start", "not-a-timestamp"},
			wantExit: 2,
			wantMsg:  "RFC 3339",
		},
		{
			name:     "created_at_start_too_recent",
			env:      task002BrokenProxyEnv(),
			args:     []string{"--live", "--created-at-start", tooRecent},
			wantExit: 2,
			wantMsg:  "24 hours",
		},
		{
			name:     "created_at_start_too_old",
			env:      task002BrokenProxyEnv(),
			args:     []string{"--live", "--created-at-start", tooOld},
			wantExit: 2,
			wantMsg:  "14 days",
		},
		{
			name:     "valid_utc_filter_passes_cli_validation_then_fails_on_missing_key",
			env:      task002BrokenProxyEnv(),
			args:     []string{"--live", "--created-at-start", validUTC},
			wantExit: 1,
			wantMsg:  "PUBG_API_KEY",
		},
		{
			name:     "valid_offset_filter_passes_cli_validation_then_fails_on_missing_key",
			env:      task002BrokenProxyEnv(),
			args:     []string{"--live", "--created-at-start", validOffset},
			wantExit: 1,
			wantMsg:  "PUBG_API_KEY",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			dataDir := filepath.Join(root, "data")
			fullArgs := append([]string{"discover", "--shard", "steam", "--data-dir", dataDir, "--run-id", "live-" + tc.name}, tc.args...)
			res := runCollector(t, root, tc.env, fullArgs...)
			if res.ExitCode != tc.wantExit {
				t.Errorf("exit=%d, want %d; stdout=%q stderr=%q", res.ExitCode, tc.wantExit, res.Stdout, res.Stderr)
			}
			if !strings.Contains(res.Stderr, tc.wantMsg) {
				t.Errorf("stderr=%q does not contain %q", res.Stderr, tc.wantMsg)
			}
			if strings.Contains(res.Stdout+res.Stderr, task002FakeAPIKey) {
				t.Errorf("API key leaked in CLI output: stdout=%q stderr=%q", res.Stdout, res.Stderr)
			}
			assertNoSnapshotPublished(t, dataDir, "live-"+tc.name)
		})
	}

	t.Run("existing_run_id_rejected_before_network_and_no_key_leak", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		if err := os.MkdirAll(filepath.Join(dataDir, "runs", "existing-run"), 0o755); err != nil {
			t.Fatal(err)
		}
		res := runCollector(t, root, task002BrokenProxyEnv("PUBG_API_KEY="+task002FakeAPIKey),
			"discover", "--live", "--shard", "steam", "--data-dir", dataDir, "--run-id", "existing-run",
		)
		if res.ExitCode != 1 || !strings.Contains(res.Stderr, "already exists") {
			t.Errorf("exit=%d stderr=%q, want exit 1 with 'already exists'", res.ExitCode, res.Stderr)
		}
		if strings.Contains(res.Stdout+res.Stderr, task002FakeAPIKey) {
			t.Errorf("API key leaked on existing run error")
		}
	})
}

// TestTask002CLI_CollectPreNetworkAndEmptySnapshot exercises the compiled collector
// binary for collect CLI contracts that operate without external network access:
// Expected outcomes:
//   - Empty snapshot runs cleanly with exit 0, no API key, and produces empty results.jsonl.
//   - Re-running collect on the same run ID fails with exit 1 ("already has results").
//   - Missing/invalid flags or non-positive --max-body-bytes fail with exit 2.
//   - Missing snapshot, malformed snapshot, or unsafe match_id inside snapshot fail with
//     exit 1 before any network request and create no files.
func TestTask002CLI_CollectPreNetworkAndEmptySnapshot(t *testing.T) {
	t.Run("empty_snapshot_succeeds_without_key_and_rerun_rejected", func(t *testing.T) {
		tmp := t.TempDir()
		dataDir := filepath.Join(tmp, "data")
		emptySnap, err := discovery.WriteSnapshot(dataDir, "empty-run", nil)
		if err != nil {
			t.Fatalf("WriteSnapshot: %v", err)
		}

		res := runCollector(t, tmp, task002BrokenProxyEnv(),
			"collect", "--snapshot", emptySnap, "--data-dir", dataDir, "--run-id", "empty-run",
		)
		if res.ExitCode != 0 {
			t.Fatalf("collect empty snapshot failed: exit=%d stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
		}
		if !strings.Contains(res.Stdout, "0 complete, 0 failed") {
			t.Errorf("stdout=%q, want '0 complete, 0 failed'", res.Stdout)
		}
		resultsPath := pubg.ResultsPath(dataDir, "empty-run")
		raw, err := os.ReadFile(resultsPath)
		if err != nil || len(raw) != 0 {
			t.Errorf("results.jsonl: err=%v len=%d, want 0 bytes", err, len(raw))
		}

		res2 := runCollector(t, tmp, task002BrokenProxyEnv(),
			"collect", "--snapshot", emptySnap, "--data-dir", dataDir, "--run-id", "empty-run",
		)
		if res2.ExitCode != 1 || !strings.Contains(res2.Stderr, "already has results") {
			t.Errorf("second collect run: exit=%d stderr=%q, want exit 1 with 'already has results'", res2.ExitCode, res2.Stderr)
		}
	})

	t.Run("bad_args_and_bad_snapshots_rejected_before_network", func(t *testing.T) {
		tmp := t.TempDir()
		badJSONSnap := writeFixtureFile(t, tmp, "bad.jsonl", "{not-json\n")
		traversalSnap := writeFixtureFile(t, tmp, "traversal.jsonl",
			`{"shard":"steam","match_id":"m1","source":"ids_file","discovered_at":"2026-12-25T00:00:00Z"}`+"\n"+
				`{"shard":"steam","match_id":"../escape","source":"ids_file","discovered_at":"2026-12-25T00:00:00Z"}`+"\n",
		)

		cases := []struct {
			name     string
			args     []string
			wantExit int
		}{
			{"missing_snapshot", []string{"--run-id", "r1"}, 2},
			{"missing_run_id", []string{"--snapshot", badJSONSnap}, 2},
			{"unsafe_run_id", []string{"--snapshot", badJSONSnap, "--run-id", "../r1"}, 2},
			{"zero_max_body", []string{"--snapshot", badJSONSnap, "--run-id", "r1", "--max-body-bytes", "0"}, 2},
			{"negative_max_body", []string{"--snapshot", badJSONSnap, "--run-id", "r1", "--max-body-bytes", "-10"}, 2},
			{"extra_positional_arg", []string{"--snapshot", badJSONSnap, "--run-id", "r1", "extra"}, 2},
			{"missing_snapshot_file", []string{"--snapshot", filepath.Join(tmp, "absent.jsonl"), "--run-id", "r1"}, 1},
			{"malformed_snapshot_line", []string{"--snapshot", badJSONSnap, "--run-id", "r1"}, 1},
			{"traversal_match_id_in_snapshot", []string{"--snapshot", traversalSnap, "--run-id", "r1"}, 1},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				root := t.TempDir()
				dataDir := filepath.Join(root, "data")
				args := append([]string{"collect", "--data-dir", dataDir}, tc.args...)
				res := runCollector(t, root, task002BrokenProxyEnv(), args...)
				if res.ExitCode != tc.wantExit || res.Stderr == "" {
					t.Errorf("exit=%d (want %d), stderr=%q", res.ExitCode, tc.wantExit, res.Stderr)
				}
				if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
					t.Errorf("dataDir created on failure: %v", err)
				}
			})
		}
	})
}
