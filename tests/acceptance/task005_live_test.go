package acceptance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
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
TASK-005 Independent QA Extension (CR-005-11, CR-005-12, CR-005-02, CR-005-03, CR-005-04, AC4 opt-in scoped live)

Expected outcomes derived independently from tasks/TASK-005.md,
docs/research/pubg-api.md, docs/architecture/data-model.md,
docs/testing/fixtures.md (F005), and docs/testing/test-strategy.md:

- Real PUBG API live verification is NOT RUN in this offline suite; every test
  here uses synthetic fixtures, injected mock transports, or a loopback trap.
- Same-prefix asset accounting (CR-005-11):
  * Outgoing requests are attributed by logical stage (match vs telemetry), not
    URL prefix. An asset under /shards/tournament/matches/{id}/... counts under
    StepTelemetry even on retries, redirects, and partial match reuse.
  * Redirect hops preserve their starting stage and match ID and strip Referer.
- Conflicting tournament ownership (CR-005-12):
  * Matches claimed by 2+ distinct tournaments are collected once, deduplicated
    in ids.jsonl, isolated with JSON null tournament_id/tournament_path in
    sources.jsonl, reported in Conflicts/tournament_conflict, and leave
    Report.Complete=false on BOTH Run and 0-GET Rerun.
- Scoped opt-in live and mock/live evidence separation (CR-005-02, AC2/AC3/AC4):
  * RunLive separates single-match scope (Matrix.Scope == "one_match") from
    evidence provenance ("mock" vs "live").
  * With an injected mock transport, RunLive enforces fixed routes, target
    tournament selection, first distinct match only, Bearer auth on listing and
    detail only, telemetry CDN host allowlist (telemetry-cdn.pubg.com or
    telemetry-cdn.playbattlegrounds.com), and the 4-GET cap, while recording
    evidence="mock", source="tournament_mock", live_verification="NOT_RUN", and
    scope="one_match" across snapshot, sidecars, matrix, and 0-GET reruns.
  * Injecting *http.Transport into RunLive is refused preflight with 0 files.
  * Synthetic tournament_live snapshots and scoped tournament_mock snapshots are
    verified offline on Rerun and CLI collect --snapshot: complete pairs reuse
    with 0 GETs, damaged/missing pairs or tampered match selections fail without
    network, and expanded (>1 match) snapshots are rejected before collection.
- Shared data root reuse and per-step provenance (CR-005-03):
  * Existing complete Bronze pairs (e.g. from F005) are preserved byte-for-byte
    with 0 redundant GETs across full and partial reuse.
  * Reused match/asset/telemetry steps (and metadata when match is unverified)
    are labeled "unverified" unless an original live matrix and matching
    sources.jsonl manifest_sha256 prove that step was fetched live.
- Empty live snapshot rerun and per-row discovery origin reconciliation (CR-005-04 / QA-005-04):
  * Rerun recovers origin from the original matrix and reconciles snapshot,
    per-row matrix discovery labels, and listing/detail sidecars with 0 GETs
    and live_verification="NOT_RUN".
  * Valid empty live snapshots keep evidence="live"; missing matrices, wrong-
    origin sidecars, missing/contradictory per-row discovery labels (e.g. only
    detail, relationships, match_ids, or listing changed), or matrix/snapshot
    contradictions downgrade affected rows and dependent discovery steps to
    "unverified", isolate unproven tournament ownership, and refuse network access.
- Rate, redirect, host, credential, and CLI boundaries:
  * Hard cap of 4 total network GETs including retries; no live discovery
    retries; redirects refused at every live stage; disallowed hosts/ports/
    schemes/userinfo rejected with 0 telemetry GETs; echoed keys rejected before
    writing; CLI opt-in validates flags, rejects arbitrary routes, records live
    attempt failure as evidence="live" / SAMPLE_INCOMPLETE / scope="one_match"
    without leaking key/ID/URL, and keeps Steam untouched.
*/

const (
	task005LiveListingURL = "https://api.pubg.com/tournaments"
	task005LiveMatchBase  = "https://api.pubg.com/shards/tournament/matches/"
)

func task005LiveAssertMatrixEvidence(t *testing.T, m tournament.Matrix, defaultEvidence, wantLiveVerification, wantScope string, overrides map[string]string) {
	t.Helper()
	if m.SchemaVersion != 1 {
		t.Errorf("matrix schema_version = %d, want 1", m.SchemaVersion)
	}
	if m.LiveVerification != wantLiveVerification {
		t.Errorf("matrix live_verification = %q, want %q", m.LiveVerification, wantLiveVerification)
	}
	if m.Scope != wantScope {
		t.Errorf("matrix scope = %q, want %q", m.Scope, wantScope)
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
		wantEv := defaultEvidence
		if overrides != nil {
			if ev, ok := overrides[step]; ok {
				wantEv = ev
			}
		}
		if row.Evidence != wantEv {
			t.Errorf("step %s evidence = %q, want %q", step, row.Evidence, wantEv)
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

func task005LiveAssertAll12Steps(t *testing.T, m tournament.Matrix, wantEvidence, wantLiveVerification, wantScope string) {
	t.Helper()
	task005LiveAssertMatrixEvidence(t, m, wantEvidence, wantLiveVerification, wantScope, nil)
}

func task005BuildStoredMatrix(runID, defaultEvidence, liveVerification, scope string, t0 time.Time, patch func(*tournament.Matrix)) tournament.Matrix {
	steps := []string{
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
	m := tournament.Matrix{
		SchemaVersion:    1,
		RunID:            runID,
		GeneratedAt:      t0.UTC(),
		LiveVerification: liveVerification,
		Scope:            scope,
		Steps:            make([]tournament.Row, 0, len(steps)),
	}
	for _, s := range steps {
		m.Steps = append(m.Steps, tournament.Row{
			Step:          s,
			Evidence:      defaultEvidence,
			ObservedAt:    t0.UTC(),
			HTTPStatus:    map[string]int{},
			MissingFields: []string{},
			Reasons:       map[string]int{},
			Conclusion:    tournament.Unknown,
		})
	}
	if patch != nil {
		patch(&m)
	}
	return m
}

func task005WriteStoredMatrix(t *testing.T, dataDir string, m tournament.Matrix) {
	t.Helper()
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatalf("marshal stored matrix %s: %v", m.RunID, err)
	}
	if err := os.MkdirAll(filepath.Dir(tournament.MatrixPath(dataDir, m.RunID)), 0o700); err != nil {
		t.Fatalf("mkdir matrix dir %s: %v", m.RunID, err)
	}
	if err := os.WriteFile(tournament.MatrixPath(dataDir, m.RunID), append(raw, '\n'), 0o600); err != nil {
		t.Fatalf("write stored matrix %s: %v", m.RunID, err)
	}
}

func task005WriteStoredSourceLine(t *testing.T, dataDir, runID, tournamentID, matchID, manifestSHA string, t0 time.Time) {
	t.Helper()
	tid := tournamentID
	dpath := storage.DetailPath(tournamentID, runID)
	src := tournament.Source{
		Shard:           pubg.LiveShard,
		MatchID:         matchID,
		RunID:           runID,
		DiscoveryMethod: "tournament",
		SourceType:      "tournament",
		TournamentID:    &tid,
		DiscoveredAt:    t0.UTC(),
		ManifestSHA256:  manifestSHA,
		MatchPath:       "bronze/matches/" + pubg.LiveShard + "/" + matchID + ".json",
		TelemetryPath:   "bronze/telemetry/" + pubg.LiveShard + "/" + matchID + ".json",
		TournamentPath:  &dpath,
	}
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(src); err != nil {
		t.Fatalf("encode stored source %s: %v", runID, err)
	}
	if err := storage.New(dataDir).SaveSources(runID, buf.Bytes()); err != nil {
		t.Fatalf("save stored sources %s: %v", runID, err)
	}
}

// TestTask005AC2_SamePrefixAssetAccounting verifies CR-005-11 (AC2):
// telemetry assets whose URLs share the match route prefix are still counted
// under StepTelemetry across normal fetches, retries, redirects, and partial
// recovery when the match file is reused on disk.
func TestTask005AC2_SamePrefixAssetAccounting(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	routes := task005Routes()

	t.Run("same_prefix_asset_url_counted_under_telemetry", func(t *testing.T) {
		dataDir := t.TempDir()
		counter := task005NewReqCounter()
		matchURL := task005LiveMatchBase + "m1"
		samePrefixTelURL := task005LiveMatchBase + "m1/telemetry.json?sig=" + task005SignedSecret1
		matchBody := task005MakeMatchJSON("tournament", "m1", samePrefixTelURL)
		telBody := task005MakeTelemetryJSON(33)

		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "same-prefix-ok",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Workers: 1,
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case matchURL:
						return task005Resp(req, http.StatusOK, matchBody), nil
					case samePrefixTelURL:
						return task005Resp(req, http.StatusOK, telBody), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock:  task005NewFakeClock(t0),
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("same-prefix Run failed: %v", err)
		}
		if !rep.Complete {
			t.Errorf("rep.Complete = false, want true")
		}
		if counter.Total() != 4 || counter.Count(matchURL) != 1 || counter.Count(samePrefixTelURL) != 1 {
			t.Errorf("request counts total=%d match=%d tel=%d, want 4, 1, 1",
				counter.Total(), counter.Count(matchURL), counter.Count(samePrefixTelURL))
		}
		for _, rec := range counter.Records() {
			if (rec.URL == matchURL || rec.URL == samePrefixTelURL) && rec.Auth != "" {
				t.Errorf("unexpected Authorization header sent to %s", rec.URL)
			}
		}

		m := task005ReadMatrix(t, dataDir, "same-prefix-ok")
		task005AssertAll12Steps(t, m, tournament.EvidenceMock)
		if r := m.Row(tournament.StepMatch); r.Requests != 1 || r.HTTPStatus["200"] != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 {
			t.Errorf("StepMatch = %+v, want requests=1 200=1 attempted=1 succeeded=1 reused=0", r)
		}
		if r := m.Row(tournament.StepTelemetry); r.Requests != 1 || r.HTTPStatus["200"] != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 {
			t.Errorf("StepTelemetry = %+v, want requests=1 200=1 attempted=1 succeeded=1 reused=0", r)
		}
		task005AssertManifestValid(t, dataDir, "tournament", "m1", matchBody, telBody)
		task005AssertNoSecretsInDir(t, dataDir, []string{task005FakeAPIKey}, []string{task005SignedSecret1})
	})

	t.Run("same_prefix_asset_retries_not_charged_to_match", func(t *testing.T) {
		dataDir := t.TempDir()
		clock := task005NewFakeClock(t0)
		counter := task005NewReqCounter()
		matchURL := task005LiveMatchBase + "m1"
		samePrefixTelURL := task005LiveMatchBase + "m1?asset=telemetry"
		var telCalls atomic.Int32

		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "same-prefix-retry",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Workers: 1,
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case matchURL:
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m1", samePrefixTelURL)), nil
					case samePrefixTelURL:
						telCalls.Add(1)
						return task005Resp(req, http.StatusServiceUnavailable, []byte("retry")), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock:  clock,
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("same-prefix retry Run failed: %v", err)
		}
		if rep.Complete {
			t.Errorf("rep.Complete = true, want false after telemetry 503 exhaustion")
		}
		if counter.Count(matchURL) != 1 || telCalls.Load() != 3 || counter.Total() != 6 {
			t.Errorf("counts total=%d match=%d tel=%d, want 6, 1, 3", counter.Total(), counter.Count(matchURL), telCalls.Load())
		}
		wantSleeps := []time.Duration{time.Second, 2 * time.Second}
		if !reflect.DeepEqual(clock.Sleeps(), wantSleeps) {
			t.Errorf("backoff sleeps = %v, want %v", clock.Sleeps(), wantSleeps)
		}
		m := task005ReadMatrix(t, dataDir, "same-prefix-retry")
		if r := m.Row(tournament.StepMatch); r.Requests != 1 || r.HTTPStatus["200"] != 1 || r.HTTPStatus["503"] != 0 || r.Succeeded != 1 {
			t.Errorf("StepMatch misattributed telemetry retries: %+v", r)
		}
		if r := m.Row(tournament.StepTelemetry); r.Requests != 3 || r.HTTPStatus["503"] != 3 || r.Attempted != 1 || r.Succeeded != 0 || r.Reasons["http_503"] != 1 {
			t.Errorf("StepTelemetry = %+v, want requests=3 503=3 attempted=1 succeeded=0 http_503=1", r)
		}
		if _, ok := storage.New(dataDir).Manifest("tournament", "m1"); ok {
			t.Errorf("failed telemetry must not publish a manifest")
		}
	})

	t.Run("redirect_hops_preserve_stage_and_match_id_across_prefixes", func(t *testing.T) {
		dataDir := t.TempDir()
		counter := task005NewReqCounter()
		matchStart := task005LiveMatchBase + "m1"
		matchRedirected := "https://cdn.invalid/alt-match/renamed-object"
		telStart := "https://cdn.invalid/start-tel?sig=" + task005SignedSecret1
		telRedirectedSamePrefix := task005LiveMatchBase + "m1/final-tel.json"
		matchBody := task005MakeMatchJSON("tournament", "m1", telStart)
		telBody := task005MakeTelemetryJSON(44)

		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "same-prefix-redirect",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Workers: 1,
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case matchStart:
						return task005Resp(req, http.StatusFound, nil, "Location", matchRedirected), nil
					case matchRedirected:
						return task005Resp(req, http.StatusOK, matchBody), nil
					case telStart:
						return task005Resp(req, http.StatusFound, nil, "Location", telRedirectedSamePrefix), nil
					case telRedirectedSamePrefix:
						return task005Resp(req, http.StatusOK, telBody), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock:  task005NewFakeClock(t0),
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("redirect accounting Run failed: %v", err)
		}
		if !rep.Complete {
			t.Errorf("rep.Complete = false, want true")
		}
		if counter.Total() != 6 {
			t.Errorf("total requests = %d, want 6 (listing, detail, 2 match hops, 2 telemetry hops)", counter.Total())
		}
		for _, rec := range counter.Records() {
			if rec.URL == matchRedirected || rec.URL == telRedirectedSamePrefix {
				if rec.Referer != "" {
					t.Errorf("redirected request to %s leaked Referer=%q", rec.URL, rec.Referer)
				}
				if rec.Auth != "" {
					t.Errorf("redirected request to %s leaked Authorization", rec.URL)
				}
			}
		}
		m := task005ReadMatrix(t, dataDir, "same-prefix-redirect")
		if r := m.Row(tournament.StepMatch); r.Requests != 2 || r.HTTPStatus["302"] != 1 || r.HTTPStatus["200"] != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 {
			t.Errorf("StepMatch = %+v, want requests=2 302=1 200=1 attempted=1 succeeded=1 reused=0", r)
		}
		if r := m.Row(tournament.StepTelemetry); r.Requests != 2 || r.HTTPStatus["302"] != 1 || r.HTTPStatus["200"] != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 {
			t.Errorf("StepTelemetry = %+v, want requests=2 302=1 200=1 attempted=1 succeeded=1 reused=0", r)
		}
		task005AssertManifestValid(t, dataDir, "tournament", "m1", matchBody, telBody)
		task005AssertNoSecretsInDir(t, dataDir, []string{task005FakeAPIKey}, []string{task005SignedSecret1})
	})

	t.Run("partial_recovery_same_prefix_asset_reuses_match", func(t *testing.T) {
		dataDir := t.TempDir()
		matchURL := task005LiveMatchBase + "m1"
		samePrefixTelURL := task005LiveMatchBase + "m1/telemetry.json"
		matchBody := task005MakeMatchJSON("tournament", "m1", samePrefixTelURL)
		telBody := task005MakeTelemetryJSON(55)

		seedRep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "seed-same-prefix",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Workers: 1,
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case matchURL:
						return task005Resp(req, http.StatusOK, matchBody), nil
					case samePrefixTelURL:
						return task005Resp(req, http.StatusOK, telBody), nil
					default:
						return nil, fmt.Errorf("unexpected seed URL: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil || !seedRep.Complete {
			t.Fatalf("seed same-prefix run failed: err=%v complete=%v", err, seedRep.Complete)
		}

		// Corrupt only telemetry on disk; match stays valid.
		telPath := filepath.Join(dataDir, "bronze", storage.Telemetry, "tournament", "m1.json")
		if err := os.WriteFile(telPath, task005MakeTelemetryJSON(999), 0o600); err != nil {
			t.Fatalf("corrupt telemetry: %v", err)
		}

		rerunCounter := task005NewReqCounter()
		rerunRep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "recover-same-prefix",
			Shard:   "tournament",
			Collector: collector.Options{
				Workers: 1,
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					rerunCounter.Record(req)
					if req.URL.String() == samePrefixTelURL {
						return task005Resp(req, http.StatusOK, telBody), nil
					}
					return nil, fmt.Errorf("unexpected rerun URL (match should be reused): %s", req.URL.String())
				}),
				Clock: task005NewFakeClock(t0.Add(time.Minute)),
			},
		}, "seed-same-prefix")
		if err != nil {
			t.Fatalf("same-prefix partial recovery Rerun failed: %v", err)
		}
		if !rerunRep.Complete {
			t.Errorf("rerunRep.Complete = false, want true")
		}
		if rerunCounter.Total() != 1 || rerunCounter.Count(samePrefixTelURL) != 1 {
			t.Errorf("rerun requests total=%d tel=%d, want 1, 1", rerunCounter.Total(), rerunCounter.Count(samePrefixTelURL))
		}
		m := task005ReadMatrix(t, dataDir, "recover-same-prefix")
		if r := m.Row(tournament.StepMatch); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 {
			t.Errorf("StepMatch = %+v, want requests=0 attempted=0 succeeded=0 reused=1", r)
		}
		if r := m.Row(tournament.StepAsset); r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 {
			t.Errorf("StepAsset = %+v, want attempted=0 succeeded=0 reused=1", r)
		}
		if r := m.Row(tournament.StepTelemetry); r.Requests != 1 || r.HTTPStatus["200"] != 1 || r.Attempted != 1 || r.Succeeded != 1 || r.Reused != 0 {
			t.Errorf("StepTelemetry = %+v, want requests=1 200=1 attempted=1 succeeded=1 reused=0", r)
		}
		if r := m.Row(tournament.StepSchema); r.Attempted != 1 || r.Succeeded != 1 {
			t.Errorf("StepSchema = %+v, want attempted=1 succeeded=1 (telemetry only)", r)
		}
		task005AssertManifestValid(t, dataDir, "tournament", "m1", matchBody, telBody)
	})
}

// TestTask005AC1_ConflictingOwnersIncompleteOnRunAndRerun verifies CR-005-12
// (AC1, AC3, F005): when 2+ distinct tournaments claim the same match, it is
// deduplicated and isolated with null tournament ownership, AND Report.Complete
// is false on both Run and 0-GET Rerun.
func TestTask005AC1_ConflictingOwnersIncompleteOnRunAndRerun(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 12, 30, 0, 0, time.UTC)
	routes := task005Routes()

	t.Run("run_and_rerun_incomplete_retain_null_owner_and_dedup", func(t *testing.T) {
		dataDir := t.TempDir()
		counter := task005NewReqCounter()
		telShared := "https://cdn.invalid/t/m-shared"
		telT1 := "https://cdn.invalid/t/m-t1"
		telT2 := "https://cdn.invalid/t/m-t2"

		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "conflict-cr12",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1", "t2"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m-shared", "m-t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t2"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t2", "m-shared", "m-t2"), "X-RateLimit-Limit", "10"), nil
					case task005LiveMatchBase + "m-shared":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m-shared", telShared)), nil
					case task005LiveMatchBase + "m-t1":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m-t1", telT1)), nil
					case task005LiveMatchBase + "m-t2":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m-t2", telT2)), nil
					case telShared:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(10)), nil
					case telT1:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(20)), nil
					case telT2:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(30)), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock:  task005NewFakeClock(t0),
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil {
			t.Fatalf("conflict Run returned unexpected local error: %v", err)
		}
		if rep.Complete {
			t.Errorf("Run Complete = true with conflicting owners, want false")
		}
		// 1 listing + 2 details + 3 distinct matches + 3 telemetries = 9 GETs.
		if counter.Total() != 9 || counter.Count(task005LiveMatchBase+"m-shared") != 1 || counter.Count(telShared) != 1 {
			t.Errorf("requests total=%d shared_match=%d shared_tel=%d, want 9, 1, 1",
				counter.Total(), counter.Count(task005LiveMatchBase+"m-shared"), counter.Count(telShared))
		}
		if !reflect.DeepEqual(rep.Conflicts, []string{"m-shared"}) {
			t.Errorf("Run Conflicts = %v, want [m-shared]", rep.Conflicts)
		}
		if len(rep.Records) != 3 {
			t.Errorf("Run distinct Records = %d, want 3", len(rep.Records))
		}
		relRow := rep.Matrix.Row(tournament.StepRelationships)
		if relRow.Reasons[tournament.ReasonConflict] != 1 || relRow.Succeeded >= relRow.Attempted {
			t.Errorf("Run StepRelationships = %+v, want tournament_conflict=1 and succeeded < attempted", relRow)
		}

		// Verify raw JSON encodes explicit null for conflicting match ownership.
		rawSources, err := os.ReadFile(storage.SourcesPath(dataDir, "conflict-cr12"))
		if err != nil {
			t.Fatalf("read sources.jsonl: %v", err)
		}
		if !bytes.Contains(rawSources, []byte(`"tournament_id":null`)) || !bytes.Contains(rawSources, []byte(`"tournament_path":null`)) {
			t.Errorf("sources.jsonl missing explicit null owner fields: %s", string(rawSources))
		}
		assertSources := func(runID string) {
			t.Helper()
			sources := task005ReadSources(t, dataDir, runID)
			if len(sources) != 3 {
				t.Fatalf("%s sources len = %d, want 3", runID, len(sources))
			}
			byMatch := map[string]tournament.Source{}
			for _, s := range sources {
				byMatch[s.MatchID] = s
			}
			if s := byMatch["m-shared"]; s.SourceType != "tournament" || s.TournamentID != nil || s.TournamentPath != nil {
				t.Errorf("%s conflicting match must isolate tournament_id/path to nil, got %+v", runID, s)
			}
			if s := byMatch["m-t1"]; s.TournamentID == nil || *s.TournamentID != "t1" || s.TournamentPath == nil || *s.TournamentPath != storage.DetailPath("t1", "conflict-cr12") {
				t.Errorf("%s unique match m-t1 wrong owner: %+v", runID, s)
			}
			if s := byMatch["m-t2"]; s.TournamentID == nil || *s.TournamentID != "t2" || s.TournamentPath == nil || *s.TournamentPath != storage.DetailPath("t2", "conflict-cr12") {
				t.Errorf("%s unique match m-t2 wrong owner: %+v", runID, s)
			}
		}
		assertSources("conflict-cr12")

		// Rerun must perform 0 GETs, keep Complete=false, and retain null isolation.
		rerunCounter := task005NewReqCounter()
		rerunRep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "conflict-cr12-rerun",
			Shard:   "tournament",
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					rerunCounter.Record(req)
					return nil, fmt.Errorf("unexpected network request on complete-pair rerun: %s", req.URL.String())
				}),
				Clock: task005NewFakeClock(t0.Add(time.Minute)),
			},
		}, "conflict-cr12")
		if err != nil {
			t.Fatalf("conflict Rerun returned unexpected local error: %v", err)
		}
		if rerunCounter.Total() != 0 {
			t.Errorf("conflict Rerun requests = %d, want 0", rerunCounter.Total())
		}
		if rerunRep.Complete {
			t.Errorf("Rerun Complete = true with conflicting owners, want false")
		}
		if !reflect.DeepEqual(rerunRep.Conflicts, []string{"m-shared"}) {
			t.Errorf("Rerun Conflicts = %v, want [m-shared]", rerunRep.Conflicts)
		}
		if rerunRep.Tournament.Summary.Skipped != 3 || rerunRep.Tournament.Summary.Complete != 0 || rerunRep.Tournament.Summary.Failed != 0 {
			t.Errorf("Rerun summary = %+v, want 3 skipped, 0 complete, 0 failed", rerunRep.Tournament.Summary)
		}
		rerunRel := rerunRep.Matrix.Row(tournament.StepRelationships)
		if rerunRel.Reused != 2 || rerunRel.Attempted != 1 || rerunRel.Succeeded != 0 || rerunRel.Reasons[tournament.ReasonConflict] != 1 {
			t.Errorf("Rerun StepRelationships = %+v, want reused=2 attempted=1 succeeded=0 tournament_conflict=1", rerunRel)
		}
		assertSources("conflict-cr12-rerun")
	})

	t.Run("three_way_conflict_still_dedups_and_incomplete", func(t *testing.T) {
		dataDir := t.TempDir()
		counter := task005NewReqCounter()
		telTri := "https://cdn.invalid/t/m-tri"

		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "conflict-3way",
			Shard:   "tournament",
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1", "t2", "t3"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m-tri"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t2"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t2", "m-tri"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t3"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t3", "m-tri"), "X-RateLimit-Limit", "10"), nil
					case task005LiveMatchBase + "m-tri":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON("tournament", "m-tri", telTri)), nil
					case telTri:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(15)), nil
					default:
						return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("3-way conflict Run failed: %v", err)
		}
		// 1 listing + 3 details + 1 match + 1 telemetry = 6 GETs.
		if counter.Total() != 6 || rep.Complete || !reflect.DeepEqual(rep.Conflicts, []string{"m-tri"}) {
			t.Errorf("3-way conflict requests=%d complete=%v conflicts=%v, want 6, false, [m-tri]",
				counter.Total(), rep.Complete, rep.Conflicts)
		}
		sources := task005ReadSources(t, dataDir, "conflict-3way")
		if len(sources) != 1 || sources[0].TournamentID != nil || sources[0].TournamentPath != nil {
			t.Errorf("3-way conflict sources = %+v, want 1 isolated record", sources)
		}

		rerunRep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "conflict-3way-rerun",
			Shard:   "tournament",
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					return nil, fmt.Errorf("unexpected GET on 3-way rerun: %s", req.URL.String())
				}),
				Clock: task005NewFakeClock(t0.Add(time.Minute)),
			},
		}, "conflict-3way")
		if err != nil {
			t.Fatalf("3-way conflict Rerun failed: %v", err)
		}
		if rerunRep.Complete || !reflect.DeepEqual(rerunRep.Conflicts, []string{"m-tri"}) {
			t.Errorf("3-way rerun complete=%v conflicts=%v, want false, [m-tri]", rerunRep.Complete, rerunRep.Conflicts)
		}
	})
}

// TestTask005AC4_ScopedLiveRunAndRerunPreservation verifies AC2, AC3, and AC4
// offline with an injected mock transport (CR-005-02): RunLive enforces single-
// match scope over fixed routes while truthfully labeling mock transport runs
// as evidence="mock", source="tournament_mock", live_verification="NOT_RUN",
// and scope="one_match", and preserves that scope across 0-GET Rerun and CLI
// collect --snapshot while blocking damaged/tampered/expanded snapshots.
func TestTask005AC4_ScopedLiveRunAndRerunPreservation(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 13, 0, 0, 0, time.UTC)

	t.Run("scoped_live_both_allowed_cdn_hosts_and_rerun_zero_get", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			telURL string
			secret string
		}{
			{
				name:   "telemetry_cdn_pubg_com",
				telURL: "https://telemetry-cdn.pubg.com/bluehole-pubg/tournament/m-first.json?sig=" + task005SignedSecret1,
				secret: task005SignedSecret1,
			},
			{
				name:   "telemetry_cdn_playbattlegrounds_com",
				telURL: "https://telemetry-cdn.playbattlegrounds.com/bluehole-pubg/tournament/m-first.json?sig=" + task005SignedSecret2,
				secret: task005SignedSecret2,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				counter := task005NewReqCounter()
				listingBody := task005MakeListingJSON("t-before", "t-target", "t-target", "t-after")
				detailBody := task005MakeDetailJSON("t-target", "m-first", "m-first", "m-second", "m-third")
				matchURL := task005LiveMatchBase + "m-first"
				matchBody := task005MakeMatchJSON(pubg.LiveShard, "m-first", tc.telURL)
				telRaw := task005MakeTelemetryJSON(42)
				telGzip := task005Gzip(t, telRaw)

				rep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
					DataDir:      dataDir,
					RunID:        "live-ok",
					TournamentID: "t-target",
					APIKey:       task005FakeAPIKey,
					Collector: collector.Options{
						Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
							counter.Record(req)
							switch req.URL.String() {
							case task005LiveListingURL:
								return task005Resp(req, http.StatusOK, listingBody, "X-RateLimit-Limit", "10"), nil
							case task005LiveListingURL + "/t-target":
								return task005Resp(req, http.StatusOK, detailBody, "X-RateLimit-Limit", "10"), nil
							case matchURL:
								return task005Resp(req, http.StatusOK, matchBody), nil
							case tc.telURL:
								return task005Resp(req, http.StatusOK, telGzip, "Content-Encoding", "gzip"), nil
							default:
								return nil, fmt.Errorf("unexpected live URL: %s", req.URL.String())
							}
						}),
						Clock:  task005NewFakeClock(t0),
						Jitter: func() time.Duration { return 0 },
					},
				})
				if err != nil {
					t.Fatalf("RunLive(%s) failed: %v", tc.name, err)
				}
				if !rep.Complete {
					t.Errorf("RunLive Complete = false, want true")
				}
				if len(rep.Records) != 1 || rep.Records[0].Shard != pubg.LiveShard ||
					rep.Records[0].MatchID != "m-first" || rep.Records[0].Source != discovery.SourceTournamentMock {
					t.Fatalf("RunLive Records = %+v, want 1 tournament_mock record for m-first", rep.Records)
				}

				// Independent request audit: exact 4 GETs, key strictly on listing/detail.
				if counter.Total() != pubg.MaxLiveRequests {
					t.Fatalf("RunLive total GETs = %d, want %d", counter.Total(), pubg.MaxLiveRequests)
				}
				wantAuth := "Bearer " + task005FakeAPIKey
				for _, rec := range counter.Records() {
					switch rec.URL {
					case task005LiveListingURL, task005LiveListingURL + "/t-target":
						if rec.Auth != wantAuth {
							t.Errorf("missing Bearer auth on %s: got %q", rec.URL, rec.Auth)
						}
					case matchURL, tc.telURL:
						if rec.Auth != "" {
							t.Errorf("Authorization leaked to %s", rec.URL)
						}
					default:
						t.Errorf("unexpected live request URL: %s", rec.URL)
					}
				}

				// Verify full raw listing/detail + sidecars are stored with evidence="mock".
				store := storage.New(dataDir)
				gotListing, err := store.Listing("live-ok")
				if err != nil || !bytes.Equal(gotListing, listingBody) {
					t.Fatalf("stored listing mismatch: err=%v", err)
				}
				listingManifestRaw, err := os.ReadFile(filepath.Join(dataDir, "bronze", "tournaments", "listings", "live-ok.manifest.json"))
				if err != nil {
					t.Fatalf("read listing manifest: %v", err)
				}
				var lm storage.ListingManifest
				if err := json.Unmarshal(listingManifestRaw, &lm); err != nil || lm.Evidence != tournament.EvidenceMock || lm.SchemaVersion != storage.SchemaVersion {
					t.Errorf("listing manifest = %+v (err=%v), want evidence=mock schema=1", lm, err)
				}
				details, err := store.Details("live-ok")
				if err != nil || len(details) != 1 {
					t.Fatalf("stored details = %+v (err=%v), want 1", details, err)
				}
				wantAllDetailKeys := []storage.MatchKey{
					{Shard: pubg.LiveShard, MatchID: "m-first"},
					{Shard: pubg.LiveShard, MatchID: "m-second"},
					{Shard: pubg.LiveShard, MatchID: "m-third"},
				}
				if details[0].TournamentID != "t-target" || details[0].Evidence != tournament.EvidenceMock ||
					!bytes.Equal(details[0].Document, detailBody) || !reflect.DeepEqual(details[0].MatchKeys, wantAllDetailKeys) {
					t.Errorf("stored detail sidecar mismatch: id=%q ev=%q keys=%+v",
						details[0].TournamentID, details[0].Evidence, details[0].MatchKeys)
				}

				// Verify scoped snapshot ids.jsonl contains only the first distinct match as tournament_mock.
				snapPath := filepath.Join(dataDir, "runs", "live-ok", "ids.jsonl")
				snapRaw, err := os.ReadFile(snapPath)
				if err != nil {
					t.Fatalf("read scoped ids.jsonl: %v", err)
				}
				snapRecs, err := discovery.ParseSnapshot(snapRaw)
				if err != nil || len(snapRecs) != 1 || snapRecs[0].MatchID != "m-first" || snapRecs[0].Source != discovery.SourceTournamentMock {
					t.Fatalf("scoped snapshot = %+v (err=%v), want 1 tournament_mock record for m-first", snapRecs, err)
				}

				// Verify Bronze pair, manifest, sources, capability matrix, and redaction.
				task005AssertManifestValid(t, dataDir, pubg.LiveShard, "m-first", matchBody, telRaw)
				task005AssertNoTempEntries(t, dataDir, pubg.LiveShard)
				sources := task005ReadSources(t, dataDir, "live-ok")
				if len(sources) != 1 || sources[0].SourceType != "tournament" || sources[0].DiscoveryMethod != "tournament" ||
					sources[0].TournamentID == nil || *sources[0].TournamentID != "t-target" ||
					sources[0].TournamentPath == nil || *sources[0].TournamentPath != storage.DetailPath("t-target", "live-ok") {
					t.Errorf("scoped sources = %+v, want 1 link to t-target", sources)
				}

				m := task005ReadMatrix(t, dataDir, "live-ok")
				task005LiveAssertAll12Steps(t, m, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
				if r := m.Row(tournament.StepListing); r.Requests != 1 || r.Succeeded != 1 || r.Conclusion != tournament.Observed {
					t.Errorf("scoped listing row = %+v", r)
				}
				if r := m.Row(tournament.StepDetail); r.Requests != 1 || r.Succeeded != 1 || !strings.Contains(r.Scope, "selected tournament") {
					t.Errorf("scoped detail row = %+v", r)
				}
				if r := m.Row(tournament.StepMatchIDs); r.Attempted != 4 || r.Succeeded != 3 || !strings.Contains(r.Scope, "first") {
					t.Errorf("scoped match_ids row = %+v", r)
				}
				for _, step := range []string{tournament.StepMatch, tournament.StepAsset, tournament.StepTelemetry} {
					r := m.Row(step)
					if r.Attempted != 1 || r.Succeeded != 1 || !strings.Contains(r.Scope, "first match") || r.Conclusion != tournament.Observed {
						t.Errorf("scoped %s row = %+v", step, r)
					}
				}
				if r := m.Row(tournament.StepRetention); r.Requests != 0 || r.Reasons[tournament.ReasonNeedsLive] != 1 || r.Conclusion != tournament.Unknown {
					t.Errorf("scoped retention must stay unknown/needs_live_samples, got %+v", r)
				}
				if r := m.Row(tournament.StepPermission); r.Attempted != 4 || r.Succeeded != 4 || r.Conclusion != tournament.Observed {
					t.Errorf("scoped permission row = %+v", r)
				}
				if r := m.Row(tournament.StepQuota); r.Requests != 2 || r.Attempted != 2 || r.Succeeded != 2 || r.Conclusion != tournament.Observed {
					t.Errorf("scoped quota row = %+v", r)
				}
				if r := m.Row(tournament.StepSchema); r.Attempted != 4 || r.Succeeded != 4 || r.Conclusion != tournament.Observed {
					t.Errorf("scoped schema row = %+v", r)
				}
				if r := m.Row(tournament.StepMetadata); r.Attempted != 1 || r.Succeeded != 1 || r.Conclusion != tournament.Observed {
					t.Errorf("scoped metadata row = %+v", r)
				}
				task005AssertNoSecretsInDir(t, dataDir, []string{task005FakeAPIKey}, []string{tc.secret})

				// Rerun must preserve single-match scope with 0 GETs (out-of-scope m-second/m-third not missing).
				rerunCounter := task005NewReqCounter()
				rerunRep, err := tournament.Rerun(context.Background(), tournament.Options{
					DataDir: dataDir,
					RunID:   "live-ok-rerun",
					Shard:   pubg.LiveShard,
					Collector: collector.Options{
						Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
							rerunCounter.Record(req)
							return nil, fmt.Errorf("scoped rerun must never touch transport: %s", req.URL.String())
						}),
						Clock: task005NewFakeClock(t0.Add(time.Minute)),
					},
				}, "live-ok")
				if err != nil {
					t.Fatalf("scoped Rerun failed: %v", err)
				}
				if rerunCounter.Total() != 0 || !rerunRep.Complete {
					t.Errorf("scoped Rerun requests=%d complete=%v, want 0, true", rerunCounter.Total(), rerunRep.Complete)
				}
				rerunMatrix := task005ReadMatrix(t, dataDir, "live-ok-rerun")
				task005LiveAssertAll12Steps(t, rerunMatrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
				for _, step := range []string{
					tournament.StepListing, tournament.StepDetail, tournament.StepRelationships,
					tournament.StepMatchIDs, tournament.StepMatch, tournament.StepAsset, tournament.StepTelemetry,
				} {
					if r := rerunMatrix.Row(step); r.Requests != 0 || r.Reused != 1 || r.Attempted != 0 || r.Conclusion != tournament.Observed {
						t.Errorf("scoped rerun %s row = %+v, want requests=0 reused=1 attempted=0 observed", step, r)
					}
				}
				rerunSources := task005ReadSources(t, dataDir, "live-ok-rerun")
				if len(rerunSources) != 1 || rerunSources[0].TournamentID == nil || *rerunSources[0].TournamentID != "t-target" {
					t.Errorf("scoped rerun sources = %+v, want 1 link to t-target", rerunSources)
				}

				// Existing CLI `collect --snapshot` against the good pair must succeed with 0 outbound proxy hits.
				env, hits := task005StartProxyTrap(t)
				cliRes := runCollector(t, dataDir, env,
					"collect", "--snapshot", snapPath, "--data-dir", dataDir, "--run-id", "live-cli-zero-get",
				)
				if cliRes.ExitCode != 0 || hits() != 0 {
					t.Fatalf("CLI collect on good scoped pair exit=%d hits=%d stdout=%q stderr=%q",
						cliRes.ExitCode, hits(), cliRes.Stdout, cliRes.Stderr)
				}
				var sum collector.Summary
				rawSum, err := os.ReadFile(collector.SummaryPath(dataDir, "live-cli-zero-get"))
				if err != nil || json.Unmarshal(rawSum, &sum) != nil {
					t.Fatalf("read scoped CLI collect summary: %v", err)
				}
				if sum.UniqueIDs != 1 || sum.Skipped != 1 || sum.Attempted != 0 || sum.Complete != 0 || sum.Failed != 0 {
					t.Errorf("scoped CLI collect summary = %+v, want 1 skipped, 0 attempted", sum)
				}
			})
		}
	})

	t.Run("live_rerun_and_cli_collect_block_damaged_or_expanded_snapshot", func(t *testing.T) {
		seedLive := func(t *testing.T) (string, string) {
			t.Helper()
			dataDir := t.TempDir()
			telURL := "https://telemetry-cdn.pubg.com/bluehole-pubg/tournament/m1.json"
			rep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
				DataDir:      dataDir,
				RunID:        "seed-live",
				TournamentID: "t1",
				APIKey:       task005FakeAPIKey,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						switch req.URL.String() {
						case task005LiveListingURL:
							return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
						case task005LiveListingURL + "/t1":
							return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1", "m2"), "X-RateLimit-Limit", "10"), nil
						case task005LiveMatchBase + "m1":
							return task005Resp(req, http.StatusOK, task005MakeMatchJSON(pubg.LiveShard, "m1", telURL)), nil
						case telURL:
							return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(19)), nil
						default:
							return nil, fmt.Errorf("unexpected seed URL: %s", req.URL.String())
						}
					}),
					Clock: task005NewFakeClock(t0),
				},
			})
			if err != nil || !rep.Complete {
				t.Fatalf("seed scoped run failed: err=%v complete=%v", err, rep.Complete)
			}
			return dataDir, filepath.Join(dataDir, "runs", "seed-live", "ids.jsonl")
		}

		// 1) Corrupt telemetry blocks tournament.Rerun (0 injected GETs) and CLI collect (0 proxy hits).
		t.Run("corrupt_live_telemetry_blocked_without_network", func(t *testing.T) {
			dataDir, snapPath := seedLive(t)
			telPath := filepath.Join(dataDir, "bronze", storage.Telemetry, pubg.LiveShard, "m1.json")
			if err := os.WriteFile(telPath, task005MakeTelemetryJSON(777), 0o600); err != nil {
				t.Fatalf("corrupt scoped telemetry: %v", err)
			}

			rerunCounter := task005NewReqCounter()
			rerunRep, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir: dataDir,
				RunID:   "rerun-damaged-live",
				Shard:   pubg.LiveShard,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						rerunCounter.Record(req)
						return nil, fmt.Errorf("damaged scoped rerun must not call injected transport: %s", req.URL.String())
					}),
					Clock: task005NewFakeClock(t0.Add(time.Minute)),
				},
			}, "seed-live")
			if err != nil {
				t.Fatalf("damaged scoped Rerun returned unexpected local error: %v", err)
			}
			if rerunCounter.Total() != 0 || rerunRep.Complete {
				t.Errorf("damaged scoped Rerun requests=%d complete=%v, want 0, false", rerunCounter.Total(), rerunRep.Complete)
			}
			task005LiveAssertAll12Steps(t, rerunRep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
			if r := rerunRep.Matrix.Row(tournament.StepTelemetry); r.Reasons[pubg.ReasonRequestRefused] != 1 {
				t.Errorf("damaged scoped Rerun telemetry row = %+v, want request_refused=1", r)
			}

			env, hits := task005StartProxyTrap(t)
			cliRes := runCollector(t, dataDir, env,
				"collect", "--snapshot", snapPath, "--data-dir", dataDir, "--run-id", "collect-damaged-live",
			)
			if cliRes.ExitCode != 1 || hits() != 0 {
				t.Errorf("CLI collect damaged scoped exit=%d hits=%d stderr=%q, want 1, 0", cliRes.ExitCode, hits(), cliRes.Stderr)
			}
			if !strings.Contains(cliRes.Stderr, discovery.SourceTournamentMock) {
				t.Errorf("CLI stderr = %q, want mention of %q", cliRes.Stderr, discovery.SourceTournamentMock)
			}
			if _, err := os.Stat(pubg.ResultsPath(dataDir, "collect-damaged-live")); !os.IsNotExist(err) {
				t.Errorf("blocked scoped collect must not create results.jsonl")
			}
		})

		// 2) Missing manifest for scoped tournament_mock also blocks CLI collect before network.
		t.Run("missing_live_manifest_blocked_in_cli_collect", func(t *testing.T) {
			dataDir, snapPath := seedLive(t)
			if err := os.Remove(filepath.Join(dataDir, "bronze", storage.Manifests, pubg.LiveShard, "m1.json")); err != nil {
				t.Fatalf("remove scoped manifest: %v", err)
			}
			env, hits := task005StartProxyTrap(t)
			cliRes := runCollector(t, dataDir, env,
				"collect", "--snapshot", snapPath, "--data-dir", dataDir, "--run-id", "collect-no-manifest-live",
			)
			if cliRes.ExitCode != 1 || hits() != 0 {
				t.Errorf("CLI collect missing-manifest scoped exit=%d hits=%d stderr=%q, want 1, 0", cliRes.ExitCode, hits(), cliRes.Stderr)
			}
			if !strings.Contains(cliRes.Stderr, discovery.SourceTournamentMock) {
				t.Errorf("CLI stderr = %q, want mention of %q", cliRes.Stderr, discovery.SourceTournamentMock)
			}
			if _, err := os.Stat(collector.SummaryPath(dataDir, "collect-no-manifest-live")); !os.IsNotExist(err) {
				t.Errorf("blocked scoped collect must not create summary.json")
			}
		})

		// 3) Synthetic tournament_live snapshot without an original matrix/pair is blocked offline and labeled unverified.
		t.Run("synthetic_tournament_live_snapshot_blocked_without_network", func(t *testing.T) {
			dataDir := t.TempDir()
			snapPath, err := discovery.WriteSnapshot(dataDir, "synth-live-snap", []discovery.Record{
				{Shard: pubg.LiveShard, MatchID: "m1", Source: discovery.SourceTournamentLive, DiscoveredAt: t0},
			})
			if err != nil {
				t.Fatalf("write synthetic tournament_live snapshot: %v", err)
			}

			env, hits := task005StartProxyTrap(t)
			cliRes := runCollector(t, dataDir, env,
				"collect", "--snapshot", snapPath, "--data-dir", dataDir, "--run-id", "collect-synth-live",
			)
			if cliRes.ExitCode != 1 || hits() != 0 {
				t.Errorf("CLI collect synthetic tournament_live exit=%d hits=%d stderr=%q, want 1, 0",
					cliRes.ExitCode, hits(), cliRes.Stderr)
			}
			if !strings.Contains(cliRes.Stderr, discovery.SourceTournamentLive) {
				t.Errorf("CLI stderr = %q, want mention of %q", cliRes.Stderr, discovery.SourceTournamentLive)
			}
			if _, err := os.Stat(pubg.ResultsPath(dataDir, "collect-synth-live")); !os.IsNotExist(err) {
				t.Errorf("blocked tournament_live collect must not create results.jsonl")
			}
			if _, err := os.Stat(collector.SummaryPath(dataDir, "collect-synth-live")); !os.IsNotExist(err) {
				t.Errorf("blocked tournament_live collect must not create summary.json")
			}

			rerunCounter := task005NewReqCounter()
			rerunRep, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir: dataDir,
				RunID:   "rerun-synth-live",
				Shard:   pubg.LiveShard,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						rerunCounter.Record(req)
						return nil, fmt.Errorf("synthetic tournament_live rerun must not call transport: %s", req.URL.String())
					}),
					Clock: task005NewFakeClock(t0.Add(time.Minute)),
				},
			}, "synth-live-snap")
			if err != nil {
				t.Fatalf("synthetic tournament_live Rerun returned unexpected local error: %v", err)
			}
			if rerunCounter.Total() != 0 || rerunRep.Complete {
				t.Errorf("synthetic tournament_live Rerun requests=%d complete=%v, want 0, false",
					rerunCounter.Total(), rerunRep.Complete)
			}
			task005LiveAssertAll12Steps(t, rerunRep.Matrix, tournament.EvidenceUnverified, tournament.LiveNotRun, tournament.ScopeOneMatch)
			if r := rerunRep.Matrix.Row(tournament.StepMatch); r.Requests != 0 || r.Reasons[pubg.ReasonRequestRefused] != 1 {
				t.Errorf("synthetic tournament_live Rerun StepMatch = %+v, want requests=0 request_refused=1", r)
			}
		})

		// 4) Tampered scoped mock snapshot (wrong match or expanded to 2 matches) is rejected with 0 GETs.
		t.Run("scoped_mock_snapshot_tampered_match_or_expanded_rejected", func(t *testing.T) {
			dataDir, snapPath := seedLive(t)
			origRaw, err := os.ReadFile(snapPath)
			if err != nil {
				t.Fatalf("read seed snapshot: %v", err)
			}

			// Replace first match m1 with second match m2 from the same detail.
			tamperedRaw := bytes.Replace(origRaw, []byte(`"m1"`), []byte(`"m2"`), 1)
			if err := os.WriteFile(snapPath, tamperedRaw, 0o600); err != nil {
				t.Fatalf("tamper snapshot to m2: %v", err)
			}
			counter := task005NewReqCounter()
			repWrongMatch, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir: dataDir,
				RunID:   "rerun-tampered-m2",
				Shard:   pubg.LiveShard,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						return nil, fmt.Errorf("tampered scoped rerun must not call transport: %s", req.URL.String())
					}),
					Clock: task005NewFakeClock(t0.Add(time.Minute)),
				},
			}, "seed-live")
			if err != nil {
				t.Fatalf("tampered-match Rerun unexpected local error: %v", err)
			}
			if counter.Total() != 0 || repWrongMatch.Complete {
				t.Errorf("tampered-match Rerun requests=%d complete=%v, want 0, false", counter.Total(), repWrongMatch.Complete)
			}
			task005LiveAssertAll12Steps(t, repWrongMatch.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
			if r := repWrongMatch.Matrix.Row(tournament.StepMatch); r.Requests != 0 || r.Reasons[pubg.ReasonRequestRefused] != 1 {
				t.Errorf("tampered-match StepMatch = %+v, want requests=0 request_refused=1", r)
			}
			if r := repWrongMatch.Matrix.Row(tournament.StepRelationships); r.Reasons[tournament.ReasonEvidenceUnproven] == 0 {
				t.Errorf("tampered-match StepRelationships = %+v, want evidence_unproven > 0", r)
			}

			// Expand the one_match mock snapshot to 2 matches.
			expandedRaw := append(append([]byte{}, origRaw...), tamperedRaw...)
			if err := os.WriteFile(snapPath, expandedRaw, 0o600); err != nil {
				t.Fatalf("expand scoped mock snapshot: %v", err)
			}
			_, err = tournament.Rerun(context.Background(), tournament.Options{
				DataDir: dataDir,
				RunID:   "rerun-expanded-mock",
				Shard:   pubg.LiveShard,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						return nil, fmt.Errorf("expanded scoped mock rerun must not call transport: %s", req.URL.String())
					}),
					Clock: task005NewFakeClock(t0.Add(2 * time.Minute)),
				},
			}, "seed-live")
			if err == nil || counter.Total() != 0 {
				t.Errorf("expanded scoped mock snapshot err=%v requests=%d, want non-nil error and 0 requests", err, counter.Total())
			}
		})

		// 5) Tampered tournament_live snapshot with >1 match is rejected before any collection.
		t.Run("expanded_two_match_live_snapshot_rejected", func(t *testing.T) {
			dataDir := t.TempDir()
			if _, err := discovery.WriteSnapshot(dataDir, "bad-live-snap", []discovery.Record{
				{Shard: pubg.LiveShard, MatchID: "m1", Source: discovery.SourceTournamentLive, DiscoveredAt: t0},
				{Shard: pubg.LiveShard, MatchID: "m2", Source: discovery.SourceTournamentLive, DiscoveredAt: t0},
			}); err != nil {
				t.Fatalf("write expanded live snapshot: %v", err)
			}
			counter := task005NewReqCounter()
			_, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir: dataDir,
				RunID:   "rerun-expanded",
				Shard:   pubg.LiveShard,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						return nil, fmt.Errorf("unexpected GET: %s", req.URL.String())
					}),
					Clock: task005NewFakeClock(t0),
				},
			}, "bad-live-snap")
			if err == nil || counter.Total() != 0 {
				t.Errorf("expanded live snapshot Rerun err=%v requests=%d, want non-nil error and 0 requests", err, counter.Total())
			}
		})
	})

	t.Run("live_incomplete_selection_not_listed_empty_and_match_404", func(t *testing.T) {
		// 1) Selected tournament not in listing -> 1 GET, not_listed, mock + NOT_RUN + one_match.
		t.Run("not_listed", func(t *testing.T) {
			dataDir := t.TempDir()
			counter := task005NewReqCounter()
			rep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
				DataDir:      dataDir,
				RunID:        "live-not-listed",
				TournamentID: "t-missing",
				APIKey:       task005FakeAPIKey,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						if req.URL.String() == task005LiveListingURL {
							return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1", "t2"), "X-RateLimit-Limit", "10"), nil
						}
						return nil, fmt.Errorf("unexpected URL when tournament not listed: %s", req.URL.String())
					}),
					Clock: task005NewFakeClock(t0),
				},
			})
			if err != nil {
				t.Fatalf("not_listed RunLive error: %v", err)
			}
			if counter.Total() != 1 || rep.Complete {
				t.Errorf("not_listed requests=%d complete=%v, want 1, false", counter.Total(), rep.Complete)
			}
			task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
			if r := rep.Matrix.Row(tournament.StepDetail); r.Requests != 0 || r.Reasons[tournament.ReasonNotListed] != 1 {
				t.Errorf("not_listed detail row = %+v, want requests=0 not_listed=1", r)
			}
		})

		// 2) Selected tournament has empty matches array -> 2 GETs, mock + NOT_RUN + one_match.
		t.Run("empty_relationships", func(t *testing.T) {
			dataDir := t.TempDir()
			counter := task005NewReqCounter()
			rep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
				DataDir:      dataDir,
				RunID:        "live-empty-rel",
				TournamentID: "t-empty",
				APIKey:       task005FakeAPIKey,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						switch req.URL.String() {
						case task005LiveListingURL:
							return task005Resp(req, http.StatusOK, task005MakeListingJSON("t-empty"), "X-RateLimit-Limit", "10"), nil
						case task005LiveListingURL + "/t-empty":
							return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t-empty"), "X-RateLimit-Limit", "10"), nil
						default:
							return nil, fmt.Errorf("unexpected URL on empty detail: %s", req.URL.String())
						}
					}),
					Clock: task005NewFakeClock(t0),
				},
			})
			if err != nil {
				t.Fatalf("empty_relationships RunLive error: %v", err)
			}
			if counter.Total() != 2 || rep.Complete || len(rep.Records) != 0 {
				t.Errorf("empty_relationships requests=%d complete=%v records=%d, want 2, false, 0",
					counter.Total(), rep.Complete, len(rep.Records))
			}
			task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
			if r := rep.Matrix.Row(tournament.StepRelationships); r.Reasons[tournament.ReasonEmpty] != 1 {
				t.Errorf("empty_relationships row = %+v, want empty=1", r)
			}
		})

		// 3) Selected match 404 -> 3 GETs, unavailable, mock + NOT_RUN + one_match, no manifest.
		t.Run("match_404", func(t *testing.T) {
			dataDir := t.TempDir()
			counter := task005NewReqCounter()
			rep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
				DataDir:      dataDir,
				RunID:        "live-match-404",
				TournamentID: "t1",
				APIKey:       task005FakeAPIKey,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						switch req.URL.String() {
						case task005LiveListingURL:
							return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
						case task005LiveListingURL + "/t1":
							return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m-gone", "m-second"), "X-RateLimit-Limit", "10"), nil
						case task005LiveMatchBase + "m-gone":
							return task005Resp(req, http.StatusNotFound, []byte(`{"errors":[]}`)), nil
						default:
							return nil, fmt.Errorf("unexpected URL on match 404: %s", req.URL.String())
						}
					}),
					Clock: task005NewFakeClock(t0),
				},
			})
			if err != nil {
				t.Fatalf("match_404 RunLive error: %v", err)
			}
			if counter.Total() != 3 || rep.Complete {
				t.Errorf("match_404 requests=%d complete=%v, want 3, false", counter.Total(), rep.Complete)
			}
			task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
			if r := rep.Matrix.Row(tournament.StepMatch); r.Requests != 1 || r.HTTPStatus["404"] != 1 || r.Reasons[pubg.ReasonUnavailable] != 1 {
				t.Errorf("match_404 match row = %+v", r)
			}
			if _, ok := storage.New(dataDir).Manifest(pubg.LiveShard, "m-gone"); ok {
				t.Errorf("404 match must not publish a manifest")
			}
		})
	})
}

// TestTask005AC2_SharedDataRootReuseProvenance verifies CR-005-03 (AC2, AC4):
// sharing a data root between mock F005 pairs and the scoped live path
// preserves existing complete pairs without overwriting or sending redundant
// GETs, and distinguishes per-step provenance ("live" vs "unverified") across
// full reuse, partial reuse (match-only or telemetry-only), replaced manifests,
// and missing sources.jsonl.
func TestTask005AC2_SharedDataRootReuseProvenance(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 13, 15, 0, 0, time.UTC)
	routes := task005Routes()
	telURL := "https://telemetry-cdn.pubg.com/bluehole-pubg/tournament/m1.json"
	matchURL := task005LiveMatchBase + "m1"
	matchBody := task005MakeMatchJSON(pubg.LiveShard, "m1", telURL)
	telBody := task005MakeTelemetryJSON(61)

	seedF005Pair := func(t *testing.T, dataDir, runID string) (origMatch, origTel, origManifest []byte) {
		t.Helper()
		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   runID,
			Shard:   pubg.LiveShard,
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Workers: 1,
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1", "t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1", "m1"), "X-RateLimit-Limit", "10"), nil
					case matchURL:
						return task005Resp(req, http.StatusOK, matchBody), nil
					case telURL:
						return task005Resp(req, http.StatusOK, telBody), nil
					default:
						return nil, fmt.Errorf("unexpected F005 seed URL: %s", req.URL.String())
					}
				}),
				Clock:  task005NewFakeClock(t0),
				Jitter: func() time.Duration { return 0 },
			},
		})
		if err != nil || !rep.Complete {
			t.Fatalf("seed F005 pair failed: err=%v complete=%v", err, rep.Complete)
		}
		store := storage.New(dataDir)
		var rErr error
		if origMatch, rErr = store.Read(storage.Matches, pubg.LiveShard, "m1"); rErr != nil {
			t.Fatalf("read seed match: %v", rErr)
		}
		if origTel, rErr = store.Read(storage.Telemetry, pubg.LiveShard, "m1"); rErr != nil {
			t.Fatalf("read seed telemetry: %v", rErr)
		}
		if origManifest, rErr = store.Read(storage.Manifests, pubg.LiveShard, "m1"); rErr != nil {
			t.Fatalf("read seed manifest: %v", rErr)
		}
		return origMatch, origTel, origManifest
	}

	t.Run("runlive_shared_root_full_and_partial_f005_reuse", func(t *testing.T) {
		dataDir := t.TempDir()
		origMatch, origTel, origManifest := seedF005Pair(t, dataDir, "f005-seed")
		store := storage.New(dataDir)

		// 1) Full reuse: RunLive in the same data root must keep the complete pair
		// byte-for-byte with 0 match/telemetry GETs and never claim SAMPLE_COMPLETE.
		fullCounter := task005NewReqCounter()
		fullRep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
			DataDir:      dataDir,
			RunID:        "live-reuse-full",
			TournamentID: "t1",
			APIKey:       task005FakeAPIKey,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					fullCounter.Record(req)
					switch req.URL.String() {
					case task005LiveListingURL:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case task005LiveListingURL + "/t1":
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					default:
						return nil, fmt.Errorf("full reuse must not re-download match/telemetry: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0.Add(time.Minute)),
			},
		})
		if err != nil {
			t.Fatalf("full reuse RunLive failed: %v", err)
		}
		if !fullRep.Complete || fullCounter.Total() != 2 {
			t.Errorf("full reuse complete=%v requests=%d, want true, 2", fullRep.Complete, fullCounter.Total())
		}
		task005LiveAssertAll12Steps(t, fullRep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
		for _, step := range []string{tournament.StepMatch, tournament.StepAsset, tournament.StepTelemetry} {
			if r := fullRep.Matrix.Row(step); r.Requests != 0 || r.Attempted != 0 || r.Succeeded != 0 || r.Reused != 1 {
				t.Errorf("full reuse %s = %+v, want requests=0 attempted=0 succeeded=0 reused=1", step, r)
			}
		}
		gotMatch, _ := store.Read(storage.Matches, pubg.LiveShard, "m1")
		gotTel, _ := store.Read(storage.Telemetry, pubg.LiveShard, "m1")
		gotManifest, _ := store.Read(storage.Manifests, pubg.LiveShard, "m1")
		if !bytes.Equal(gotMatch, origMatch) || !bytes.Equal(gotTel, origTel) || !bytes.Equal(gotManifest, origManifest) {
			t.Errorf("full reuse altered pre-existing complete F005 Bronze pair or manifest")
		}

		// 2) Partial reuse (match reused from F005, telemetry corrupted -> 3 GETs, 0 match GETs).
		telPath := filepath.Join(dataDir, "bronze", storage.Telemetry, pubg.LiveShard, "m1.json")
		if err := os.WriteFile(telPath, task005MakeTelemetryJSON(888), 0o600); err != nil {
			t.Fatalf("corrupt telemetry: %v", err)
		}
		partialMatchCounter := task005NewReqCounter()
		partialMatchRep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
			DataDir:      dataDir,
			RunID:        "live-reuse-match-only",
			TournamentID: "t1",
			APIKey:       task005FakeAPIKey,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					partialMatchCounter.Record(req)
					switch req.URL.String() {
					case task005LiveListingURL:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case task005LiveListingURL + "/t1":
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case telURL:
						return task005Resp(req, http.StatusOK, telBody), nil
					default:
						return nil, fmt.Errorf("match-only reuse must not fetch %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0.Add(2 * time.Minute)),
			},
		})
		if err != nil {
			t.Fatalf("partial match reuse RunLive failed: %v", err)
		}
		if !partialMatchRep.Complete || partialMatchCounter.Total() != 3 || partialMatchCounter.Count(telURL) != 1 {
			t.Errorf("partial match reuse complete=%v total=%d tel=%d, want true, 3, 1",
				partialMatchRep.Complete, partialMatchCounter.Total(), partialMatchCounter.Count(telURL))
		}
		task005LiveAssertAll12Steps(t, partialMatchRep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
		if r := partialMatchRep.Matrix.Row(tournament.StepMatch); r.Requests != 0 || r.Reused != 1 || r.Attempted != 0 {
			t.Errorf("partial match reuse StepMatch = %+v, want requests=0 reused=1 attempted=0", r)
		}
		if r := partialMatchRep.Matrix.Row(tournament.StepAsset); r.Reused != 1 || r.Attempted != 0 {
			t.Errorf("partial match reuse StepAsset = %+v, want reused=1 attempted=0", r)
		}
		if r := partialMatchRep.Matrix.Row(tournament.StepTelemetry); r.Requests != 1 || r.Succeeded != 1 || r.Reused != 0 {
			t.Errorf("partial match reuse StepTelemetry = %+v, want requests=1 succeeded=1 reused=0", r)
		}
		task005AssertManifestValid(t, dataDir, pubg.LiveShard, "m1", origMatch, telBody)

		// 3) Partial reuse (telemetry reused from F005, match corrupted -> 3 GETs, 0 telemetry GETs).
		matchPath := filepath.Join(dataDir, "bronze", storage.Matches, pubg.LiveShard, "m1.json")
		if err := os.WriteFile(matchPath, []byte(`{"broken":true}`), 0o600); err != nil {
			t.Fatalf("corrupt match: %v", err)
		}
		partialTelCounter := task005NewReqCounter()
		partialTelRep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
			DataDir:      dataDir,
			RunID:        "live-reuse-tel-only",
			TournamentID: "t1",
			APIKey:       task005FakeAPIKey,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					partialTelCounter.Record(req)
					switch req.URL.String() {
					case task005LiveListingURL:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case task005LiveListingURL + "/t1":
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case matchURL:
						return task005Resp(req, http.StatusOK, matchBody), nil
					default:
						return nil, fmt.Errorf("telemetry-only reuse must not fetch %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0.Add(3 * time.Minute)),
			},
		})
		if err != nil {
			t.Fatalf("partial telemetry reuse RunLive failed: %v", err)
		}
		if !partialTelRep.Complete || partialTelCounter.Total() != 3 || partialTelCounter.Count(matchURL) != 1 {
			t.Errorf("partial telemetry reuse complete=%v total=%d match=%d, want true, 3, 1",
				partialTelRep.Complete, partialTelCounter.Total(), partialTelCounter.Count(matchURL))
		}
		task005LiveAssertAll12Steps(t, partialTelRep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
		if r := partialTelRep.Matrix.Row(tournament.StepMatch); r.Requests != 1 || r.Succeeded != 1 || r.Reused != 0 {
			t.Errorf("partial telemetry reuse StepMatch = %+v, want requests=1 succeeded=1 reused=0", r)
		}
		if r := partialTelRep.Matrix.Row(tournament.StepAsset); r.Succeeded != 1 || r.Reused != 0 {
			t.Errorf("partial telemetry reuse StepAsset = %+v, want succeeded=1 reused=0", r)
		}
		if r := partialTelRep.Matrix.Row(tournament.StepTelemetry); r.Requests != 0 || r.Reused != 1 || r.Attempted != 0 {
			t.Errorf("partial telemetry reuse StepTelemetry = %+v, want requests=0 reused=1 attempted=0", r)
		}
		task005AssertManifestValid(t, dataDir, pubg.LiveShard, "m1", matchBody, origTel)
	})

	t.Run("live_rerun_distinguishes_proven_live_vs_reused_or_replaced_pairs", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			patchOrig     func(*tournament.Matrix)
			writeSources  bool
			overrideSHA   string
			wantOverrides map[string]string
		}{
			{
				name: "proven_live_pair_keeps_live_evidence",
				patchOrig: func(m *tournament.Matrix) {
					for _, step := range []string{
						tournament.StepListing, tournament.StepDetail, tournament.StepRelationships,
						tournament.StepMatchIDs, tournament.StepMatch, tournament.StepAsset,
						tournament.StepTelemetry, tournament.StepMetadata,
					} {
						r := m.Row(step)
						r.Attempted, r.Succeeded, r.Conclusion = 1, 1, tournament.Observed
					}
				},
				writeSources:  true,
				wantOverrides: nil,
			},
			{
				name: "both_match_and_telemetry_reused_from_f005_marked_unverified",
				patchOrig: func(m *tournament.Matrix) {
					m.LiveVerification = tournament.LiveSampleIncomplete
					for _, step := range []string{tournament.StepListing, tournament.StepDetail, tournament.StepRelationships, tournament.StepMatchIDs} {
						r := m.Row(step)
						r.Attempted, r.Succeeded, r.Conclusion = 1, 1, tournament.Observed
					}
					for _, step := range []string{tournament.StepMatch, tournament.StepAsset, tournament.StepTelemetry} {
						r := m.Row(step)
						r.Evidence = tournament.EvidenceUnverified
						r.Reused, r.Conclusion = 1, tournament.Observed
					}
					m.Row(tournament.StepMetadata).Evidence = tournament.EvidenceUnverified
					m.Row(tournament.StepMetadata).Attempted = 1
					m.Row(tournament.StepMetadata).Succeeded = 1
				},
				writeSources: true,
				wantOverrides: map[string]string{
					tournament.StepMatch:     tournament.EvidenceUnverified,
					tournament.StepAsset:     tournament.EvidenceUnverified,
					tournament.StepTelemetry: tournament.EvidenceUnverified,
					tournament.StepMetadata:  tournament.EvidenceUnverified,
				},
			},
			{
				name: "partial_reuse_match_reused_telemetry_live",
				patchOrig: func(m *tournament.Matrix) {
					m.LiveVerification = tournament.LiveSampleIncomplete
					for _, step := range []string{
						tournament.StepListing, tournament.StepDetail, tournament.StepRelationships,
						tournament.StepMatchIDs, tournament.StepTelemetry,
					} {
						r := m.Row(step)
						r.Attempted, r.Succeeded, r.Conclusion = 1, 1, tournament.Observed
					}
					for _, step := range []string{tournament.StepMatch, tournament.StepAsset} {
						r := m.Row(step)
						r.Evidence = tournament.EvidenceUnverified
						r.Reused, r.Conclusion = 1, tournament.Observed
					}
					m.Row(tournament.StepMetadata).Evidence = tournament.EvidenceUnverified
				},
				writeSources: true,
				wantOverrides: map[string]string{
					tournament.StepMatch:    tournament.EvidenceUnverified,
					tournament.StepAsset:    tournament.EvidenceUnverified,
					tournament.StepMetadata: tournament.EvidenceUnverified,
				},
			},
			{
				name: "partial_reuse_match_live_telemetry_reused",
				patchOrig: func(m *tournament.Matrix) {
					m.LiveVerification = tournament.LiveSampleIncomplete
					for _, step := range []string{
						tournament.StepListing, tournament.StepDetail, tournament.StepRelationships,
						tournament.StepMatchIDs, tournament.StepMatch, tournament.StepAsset, tournament.StepMetadata,
					} {
						r := m.Row(step)
						r.Attempted, r.Succeeded, r.Conclusion = 1, 1, tournament.Observed
					}
					tel := m.Row(tournament.StepTelemetry)
					tel.Evidence = tournament.EvidenceUnverified
					tel.Reused, tel.Conclusion = 1, tournament.Observed
				},
				writeSources: true,
				wantOverrides: map[string]string{
					tournament.StepTelemetry: tournament.EvidenceUnverified,
				},
			},
			{
				name: "manifest_replaced_after_live_run_marked_unverified",
				patchOrig: func(m *tournament.Matrix) {
					for _, step := range []string{
						tournament.StepListing, tournament.StepDetail, tournament.StepRelationships,
						tournament.StepMatchIDs, tournament.StepMatch, tournament.StepAsset,
						tournament.StepTelemetry, tournament.StepMetadata,
					} {
						r := m.Row(step)
						r.Attempted, r.Succeeded, r.Conclusion = 1, 1, tournament.Observed
					}
				},
				writeSources: true,
				overrideSHA:  strings.Repeat("0", 64),
				wantOverrides: map[string]string{
					tournament.StepMatch:     tournament.EvidenceUnverified,
					tournament.StepAsset:     tournament.EvidenceUnverified,
					tournament.StepTelemetry: tournament.EvidenceUnverified,
					tournament.StepMetadata:  tournament.EvidenceUnverified,
				},
			},
			{
				name: "missing_sources_jsonl_marked_unverified",
				patchOrig: func(m *tournament.Matrix) {
					for _, step := range []string{
						tournament.StepListing, tournament.StepDetail, tournament.StepRelationships,
						tournament.StepMatchIDs, tournament.StepMatch, tournament.StepAsset,
						tournament.StepTelemetry, tournament.StepMetadata,
					} {
						r := m.Row(step)
						r.Attempted, r.Succeeded, r.Conclusion = 1, 1, tournament.Observed
					}
				},
				writeSources: false,
				wantOverrides: map[string]string{
					tournament.StepMatch:     tournament.EvidenceUnverified,
					tournament.StepAsset:     tournament.EvidenceUnverified,
					tournament.StepTelemetry: tournament.EvidenceUnverified,
					tournament.StepMetadata:  tournament.EvidenceUnverified,
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				origMatch, origTel, origManifest := seedF005Pair(t, dataDir, "f005-base")
				store := storage.New(dataDir)

				origRun := "live-orig"
				if err := store.SaveListing(origRun, tournament.EvidenceLive, task005MakeListingJSON("t1"), t0); err != nil {
					t.Fatalf("save live listing: %v", err)
				}
				if err := store.SaveDetail("t1", origRun, tournament.EvidenceLive, task005MakeDetailJSON("t1", "m1"), t0,
					[]storage.MatchKey{{Shard: pubg.LiveShard, MatchID: "m1"}}); err != nil {
					t.Fatalf("save live detail: %v", err)
				}
				if _, err := discovery.WriteSnapshot(dataDir, origRun, []discovery.Record{
					{Shard: pubg.LiveShard, MatchID: "m1", Source: discovery.SourceTournamentLive, DiscoveredAt: t0},
				}); err != nil {
					t.Fatalf("write live snapshot: %v", err)
				}
				origMatrix := task005BuildStoredMatrix(origRun, tournament.EvidenceLive, tournament.LiveSampleComplete, tournament.ScopeOneMatch, t0, tc.patchOrig)
				task005WriteStoredMatrix(t, dataDir, origMatrix)
				if tc.writeSources {
					sha := storage.DigestOf(origManifest).SHA256
					if tc.overrideSHA != "" {
						sha = tc.overrideSHA
					}
					task005WriteStoredSourceLine(t, dataDir, origRun, "t1", "m1", sha, t0)
				}

				counter := task005NewReqCounter()
				rerunRep, err := tournament.Rerun(context.Background(), tournament.Options{
					DataDir: dataDir,
					RunID:   "live-orig-rerun",
					Shard:   pubg.LiveShard,
					Collector: collector.Options{
						Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
							counter.Record(req)
							return nil, fmt.Errorf("unexpected GET during provenance rerun: %s", req.URL.String())
						}),
						Clock: task005NewFakeClock(t0.Add(time.Minute)),
					},
				}, origRun)
				if err != nil {
					t.Fatalf("%s Rerun error: %v", tc.name, err)
				}
				if counter.Total() != 0 || !rerunRep.Complete {
					t.Errorf("%s requests=%d complete=%v, want 0, true", tc.name, counter.Total(), rerunRep.Complete)
				}
				task005LiveAssertMatrixEvidence(t, rerunRep.Matrix, tournament.EvidenceLive, tournament.LiveNotRun, tournament.ScopeOneMatch, tc.wantOverrides)

				gotMatch, _ := store.Read(storage.Matches, pubg.LiveShard, "m1")
				gotTel, _ := store.Read(storage.Telemetry, pubg.LiveShard, "m1")
				gotManifest, _ := store.Read(storage.Manifests, pubg.LiveShard, "m1")
				if !bytes.Equal(gotMatch, origMatch) || !bytes.Equal(gotTel, origTel) || !bytes.Equal(gotManifest, origManifest) {
					t.Errorf("%s rerun altered pre-existing Bronze pair or manifest", tc.name)
				}
			})
		}
	})
}

// TestTask005AC2_EmptyLiveRerunAndSidecarOrigin verifies CR-005-04 / QA-005-04
// (AC2): Rerun recovers origin from the stored matrix, reconciles snapshot,
// per-row discovery labels, and listing/detail sidecars with 0 GETs and
// live_verification="NOT_RUN", preserves "live" on valid empty live snapshots,
// and marks missing/wrong-origin/contradictory evidence and dependent steps
// "unverified" without misattributing ownership.
func TestTask005AC2_EmptyLiveRerunAndSidecarOrigin(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 13, 25, 0, 0, time.UTC)
	routes := task005Routes()
	telURL := "https://telemetry-cdn.pubg.com/bluehole-pubg/tournament/m1.json"

	seedCompletePair := func(t *testing.T, dataDir string) []byte {
		t.Helper()
		rep, err := tournament.Run(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "pair-seed",
			Shard:   pubg.LiveShard,
			APIKey:  task005FakeAPIKey,
			Routes:  routes,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					switch req.URL.String() {
					case routes.Listing:
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					case routes.Detail("t1"):
						return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
					case task005LiveMatchBase + "m1":
						return task005Resp(req, http.StatusOK, task005MakeMatchJSON(pubg.LiveShard, "m1", telURL)), nil
					case telURL:
						return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(29)), nil
					default:
						return nil, fmt.Errorf("unexpected pair seed URL: %s", req.URL.String())
					}
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil || !rep.Complete {
			t.Fatalf("seed complete pair failed: err=%v complete=%v", err, rep.Complete)
		}
		raw, err := storage.New(dataDir).Read(storage.Manifests, pubg.LiveShard, "m1")
		if err != nil {
			t.Fatalf("read seeded manifest: %v", err)
		}
		return raw
	}

	t.Run("empty_live_snapshot_preserves_live_origin_zero_get", func(t *testing.T) {
		dataDir := t.TempDir()
		store := storage.New(dataDir)
		origRun := "live-empty-orig"

		if err := store.SaveListing(origRun, tournament.EvidenceLive, task005MakeListingJSON("t-empty"), t0); err != nil {
			t.Fatalf("save empty live listing: %v", err)
		}
		if err := store.SaveDetail("t-empty", origRun, tournament.EvidenceLive, task005MakeDetailJSON("t-empty"), t0, nil); err != nil {
			t.Fatalf("save empty live detail: %v", err)
		}
		if _, err := discovery.WriteSnapshot(dataDir, origRun, nil); err != nil {
			t.Fatalf("write empty snapshot: %v", err)
		}
		task005WriteStoredMatrix(t, dataDir, task005BuildStoredMatrix(origRun, tournament.EvidenceLive, tournament.LiveSampleIncomplete, tournament.ScopeOneMatch, t0, func(m *tournament.Matrix) {
			for _, step := range []string{tournament.StepListing, tournament.StepDetail, tournament.StepRelationships} {
				r := m.Row(step)
				r.Attempted, r.Succeeded, r.Conclusion = 1, 1, tournament.Observed
			}
			m.Row(tournament.StepRelationships).Reasons[tournament.ReasonEmpty] = 1
		}))

		counter := task005NewReqCounter()
		rep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "live-empty-rerun",
			Shard:   pubg.LiveShard,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					return nil, fmt.Errorf("empty live rerun must not send GET: %s", req.URL.String())
				}),
				Clock: task005NewFakeClock(t0.Add(time.Minute)),
			},
		}, origRun)
		if err != nil {
			t.Fatalf("empty live Rerun failed: %v", err)
		}
		if counter.Total() != 0 || rep.Complete || len(rep.Records) != 0 {
			t.Errorf("empty live Rerun requests=%d complete=%v records=%d, want 0, false, 0",
				counter.Total(), rep.Complete, len(rep.Records))
		}
		task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceLive, tournament.LiveNotRun, tournament.ScopeOneMatch)
		for _, step := range []string{tournament.StepListing, tournament.StepDetail, tournament.StepRelationships} {
			if r := rep.Matrix.Row(step); r.Requests != 0 || r.Reused != 1 || r.Attempted != 0 || r.Conclusion != tournament.Observed {
				t.Errorf("empty live Rerun %s = %+v, want requests=0 reused=1 attempted=0 observed", step, r)
			}
		}
		if r := rep.Matrix.Row(tournament.StepMatchIDs); r.Reused != 0 {
			t.Errorf("empty live Rerun StepMatchIDs = %+v, want reused=0", r)
		}
	})

	t.Run("empty_snapshot_without_matrix_marked_unverified_zero_get", func(t *testing.T) {
		dataDir := t.TempDir()
		store := storage.New(dataDir)
		origRun := "empty-no-matrix"

		if err := store.SaveListing(origRun, tournament.EvidenceLive, task005MakeListingJSON("t-empty"), t0); err != nil {
			t.Fatalf("save listing: %v", err)
		}
		if err := store.SaveDetail("t-empty", origRun, tournament.EvidenceLive, task005MakeDetailJSON("t-empty"), t0, nil); err != nil {
			t.Fatalf("save detail: %v", err)
		}
		if _, err := discovery.WriteSnapshot(dataDir, origRun, nil); err != nil {
			t.Fatalf("write empty snapshot: %v", err)
		}

		counter := task005NewReqCounter()
		rep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "empty-no-matrix-rerun",
			Shard:   pubg.LiveShard,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					return nil, fmt.Errorf("matrix-less empty rerun must not send GET: %s", req.URL.String())
				}),
				Clock: task005NewFakeClock(t0.Add(time.Minute)),
			},
		}, origRun)
		if err != nil {
			t.Fatalf("matrix-less empty Rerun failed: %v", err)
		}
		if counter.Total() != 0 || rep.Complete {
			t.Errorf("matrix-less empty Rerun requests=%d complete=%v, want 0, false", counter.Total(), rep.Complete)
		}
		task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceUnverified, tournament.LiveNotRun, "")
		if r := rep.Matrix.Row(tournament.StepListing); r.Reused != 0 || r.Reasons[tournament.ReasonEvidenceUnproven] != 1 {
			t.Errorf("matrix-less empty StepListing = %+v, want reused=0 evidence_unproven=1", r)
		}
		if r := rep.Matrix.Row(tournament.StepRelationships); r.Reused != 0 || r.Reasons[tournament.ReasonEvidenceUnproven] != 1 {
			t.Errorf("matrix-less empty StepRelationships = %+v, want reused=0 evidence_unproven=1", r)
		}
	})

	t.Run("wrong_origin_listing_sidecar_downgrades_listing_and_blocks_complete", func(t *testing.T) {
		dataDir := t.TempDir()
		manifestRaw := seedCompletePair(t, dataDir)
		store := storage.New(dataDir)
		origRun := "live-bad-listing-origin"

		// Matrix and detail claim live, but listing sidecar says mock.
		if err := store.SaveListing(origRun, tournament.EvidenceMock, task005MakeListingJSON("t1"), t0); err != nil {
			t.Fatalf("save wrong-origin listing: %v", err)
		}
		if err := store.SaveDetail("t1", origRun, tournament.EvidenceLive, task005MakeDetailJSON("t1", "m1"), t0,
			[]storage.MatchKey{{Shard: pubg.LiveShard, MatchID: "m1"}}); err != nil {
			t.Fatalf("save live detail: %v", err)
		}
		if _, err := discovery.WriteSnapshot(dataDir, origRun, []discovery.Record{
			{Shard: pubg.LiveShard, MatchID: "m1", Source: discovery.SourceTournamentLive, DiscoveredAt: t0},
		}); err != nil {
			t.Fatalf("write snapshot: %v", err)
		}
		task005WriteStoredMatrix(t, dataDir, task005BuildStoredMatrix(origRun, tournament.EvidenceLive, tournament.LiveSampleComplete, tournament.ScopeOneMatch, t0, func(m *tournament.Matrix) {
			for _, step := range []string{
				tournament.StepListing, tournament.StepDetail, tournament.StepRelationships,
				tournament.StepMatchIDs, tournament.StepMatch, tournament.StepAsset,
				tournament.StepTelemetry, tournament.StepMetadata,
			} {
				r := m.Row(step)
				r.Attempted, r.Succeeded, r.Conclusion = 1, 1, tournament.Observed
			}
		}))
		task005WriteStoredSourceLine(t, dataDir, origRun, "t1", "m1", storage.DigestOf(manifestRaw).SHA256, t0)

		counter := task005NewReqCounter()
		rep, err := tournament.Rerun(context.Background(), tournament.Options{
			DataDir: dataDir,
			RunID:   "live-bad-listing-rerun",
			Shard:   pubg.LiveShard,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					counter.Record(req)
					return nil, fmt.Errorf("wrong-origin listing rerun must not send GET: %s", req.URL.String())
				}),
				Clock: task005NewFakeClock(t0.Add(time.Minute)),
			},
		}, origRun)
		if err != nil {
			t.Fatalf("wrong-origin listing Rerun failed: %v", err)
		}
		if counter.Total() != 0 || rep.Complete {
			t.Errorf("wrong-origin listing Rerun requests=%d complete=%v, want 0, false", counter.Total(), rep.Complete)
		}
		task005LiveAssertMatrixEvidence(t, rep.Matrix, tournament.EvidenceLive, tournament.LiveNotRun, tournament.ScopeOneMatch, map[string]string{
			tournament.StepListing: tournament.EvidenceUnverified,
		})
		if r := rep.Matrix.Row(tournament.StepListing); r.Reused != 0 || r.Reasons[tournament.ReasonEvidenceUnproven] != 1 || r.Conclusion != tournament.Unknown {
			t.Errorf("wrong-origin StepListing = %+v, want reused=0 evidence_unproven=1 unknown", r)
		}
	})

	t.Run("wrong_origin_detail_sidecar_downgrades_detail_and_isolates_source", func(t *testing.T) {
		t.Run("empty_live_snapshot_with_mock_detail_sidecar", func(t *testing.T) {
			dataDir := t.TempDir()
			store := storage.New(dataDir)
			origRun := "live-empty-bad-detail"

			if err := store.SaveListing(origRun, tournament.EvidenceLive, task005MakeListingJSON("t-empty"), t0); err != nil {
				t.Fatalf("save listing: %v", err)
			}
			if err := store.SaveDetail("t-empty", origRun, tournament.EvidenceMock, task005MakeDetailJSON("t-empty"), t0, nil); err != nil {
				t.Fatalf("save mock detail: %v", err)
			}
			if _, err := discovery.WriteSnapshot(dataDir, origRun, nil); err != nil {
				t.Fatalf("write empty snapshot: %v", err)
			}
			task005WriteStoredMatrix(t, dataDir, task005BuildStoredMatrix(origRun, tournament.EvidenceLive, tournament.LiveSampleIncomplete, tournament.ScopeOneMatch, t0, func(m *tournament.Matrix) {
				m.Row(tournament.StepListing).Attempted, m.Row(tournament.StepListing).Succeeded = 1, 1
				m.Row(tournament.StepDetail).Attempted, m.Row(tournament.StepDetail).Succeeded = 1, 1
			}))

			counter := task005NewReqCounter()
			rep, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir: dataDir,
				RunID:   "live-empty-bad-detail-rerun",
				Shard:   pubg.LiveShard,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						return nil, fmt.Errorf("unexpected GET: %s", req.URL.String())
					}),
					Clock: task005NewFakeClock(t0.Add(time.Minute)),
				},
			}, origRun)
			if err != nil {
				t.Fatalf("empty bad-detail Rerun failed: %v", err)
			}
			if counter.Total() != 0 || rep.Complete {
				t.Errorf("empty bad-detail Rerun requests=%d complete=%v, want 0, false", counter.Total(), rep.Complete)
			}
			task005LiveAssertMatrixEvidence(t, rep.Matrix, tournament.EvidenceLive, tournament.LiveNotRun, tournament.ScopeOneMatch, map[string]string{
				tournament.StepDetail:        tournament.EvidenceUnverified,
				tournament.StepRelationships: tournament.EvidenceUnverified,
				tournament.StepMatchIDs:      tournament.EvidenceUnverified,
			})
			if r := rep.Matrix.Row(tournament.StepListing); r.Reused != 1 || r.Conclusion != tournament.Observed {
				t.Errorf("empty bad-detail StepListing = %+v, want reused=1 observed", r)
			}
			if r := rep.Matrix.Row(tournament.StepDetail); r.Reused != 0 || r.Reasons[tournament.ReasonEvidenceUnproven] != 1 {
				t.Errorf("empty bad-detail StepDetail = %+v, want reused=0 evidence_unproven=1", r)
			}
			if r := rep.Matrix.Row(tournament.StepRelationships); r.Reused != 0 || r.Reasons[tournament.ReasonEvidenceUnproven] < 1 {
				t.Errorf("empty bad-detail StepRelationships = %+v, want reused=0 evidence_unproven>=1", r)
			}
		})

		t.Run("match_live_snapshot_with_mock_detail_sidecar_nulls_owner", func(t *testing.T) {
			dataDir := t.TempDir()
			manifestRaw := seedCompletePair(t, dataDir)
			store := storage.New(dataDir)
			origRun := "live-m1-bad-detail"

			if err := store.SaveListing(origRun, tournament.EvidenceLive, task005MakeListingJSON("t1"), t0); err != nil {
				t.Fatalf("save listing: %v", err)
			}
			if err := store.SaveDetail("t1", origRun, tournament.EvidenceMock, task005MakeDetailJSON("t1", "m1"), t0,
				[]storage.MatchKey{{Shard: pubg.LiveShard, MatchID: "m1"}}); err != nil {
				t.Fatalf("save mock detail: %v", err)
			}
			if _, err := discovery.WriteSnapshot(dataDir, origRun, []discovery.Record{
				{Shard: pubg.LiveShard, MatchID: "m1", Source: discovery.SourceTournamentLive, DiscoveredAt: t0},
			}); err != nil {
				t.Fatalf("write snapshot: %v", err)
			}
			task005WriteStoredMatrix(t, dataDir, task005BuildStoredMatrix(origRun, tournament.EvidenceLive, tournament.LiveSampleComplete, tournament.ScopeOneMatch, t0, func(m *tournament.Matrix) {
				for _, step := range []string{
					tournament.StepListing, tournament.StepDetail, tournament.StepRelationships,
					tournament.StepMatchIDs, tournament.StepMatch, tournament.StepAsset,
					tournament.StepTelemetry, tournament.StepMetadata,
				} {
					r := m.Row(step)
					r.Attempted, r.Succeeded, r.Conclusion = 1, 1, tournament.Observed
				}
			}))
			task005WriteStoredSourceLine(t, dataDir, origRun, "t1", "m1", storage.DigestOf(manifestRaw).SHA256, t0)

			counter := task005NewReqCounter()
			rep, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir: dataDir,
				RunID:   "live-m1-bad-detail-rerun",
				Shard:   pubg.LiveShard,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						return nil, fmt.Errorf("unexpected GET: %s", req.URL.String())
					}),
					Clock: task005NewFakeClock(t0.Add(time.Minute)),
				},
			}, origRun)
			if err != nil {
				t.Fatalf("match bad-detail Rerun failed: %v", err)
			}
			if counter.Total() != 0 || rep.Complete {
				t.Errorf("match bad-detail Rerun requests=%d complete=%v, want 0, false", counter.Total(), rep.Complete)
			}
			task005LiveAssertMatrixEvidence(t, rep.Matrix, tournament.EvidenceLive, tournament.LiveNotRun, tournament.ScopeOneMatch, map[string]string{
				tournament.StepDetail:        tournament.EvidenceUnverified,
				tournament.StepRelationships: tournament.EvidenceUnverified,
				tournament.StepMatchIDs:      tournament.EvidenceUnverified,
			})
			sources := task005ReadSources(t, dataDir, "live-m1-bad-detail-rerun")
			if len(sources) != 1 || sources[0].TournamentID != nil || sources[0].TournamentPath != nil {
				t.Errorf("wrong-origin detail must isolate tournament owner to nil, got %+v", sources)
			}
		})
	})

	t.Run("contradictory_matrix_and_snapshot_sources_marked_unverified_zero_get", func(t *testing.T) {
		for _, tc := range []struct {
			name            string
			matrixEvidence  string
			matrixScope     string
			snapshotSource  string
			sidecarEvidence string
			seedPair        bool
		}{
			{
				name:            "mock_matrix_with_live_snapshot",
				matrixEvidence:  tournament.EvidenceMock,
				matrixScope:     "",
				snapshotSource:  discovery.SourceTournamentLive,
				sidecarEvidence: tournament.EvidenceLive,
				seedPair:        true,
			},
			{
				name:            "live_matrix_with_mock_snapshot",
				matrixEvidence:  tournament.EvidenceLive,
				matrixScope:     tournament.ScopeOneMatch,
				snapshotSource:  discovery.SourceTournamentMock,
				sidecarEvidence: tournament.EvidenceMock,
				seedPair:        true,
			},
			{
				name:            "live_matrix_with_mock_snapshot_missing_pair_blocks_network",
				matrixEvidence:  tournament.EvidenceLive,
				matrixScope:     tournament.ScopeOneMatch,
				snapshotSource:  discovery.SourceTournamentMock,
				sidecarEvidence: tournament.EvidenceMock,
				seedPair:        false,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				if tc.seedPair {
					seedCompletePair(t, dataDir)
				}
				store := storage.New(dataDir)
				origRun := "contradict-orig"

				if err := store.SaveListing(origRun, tc.sidecarEvidence, task005MakeListingJSON("t1"), t0); err != nil {
					t.Fatalf("save listing: %v", err)
				}
				if err := store.SaveDetail("t1", origRun, tc.sidecarEvidence, task005MakeDetailJSON("t1", "m1"), t0,
					[]storage.MatchKey{{Shard: pubg.LiveShard, MatchID: "m1"}}); err != nil {
					t.Fatalf("save detail: %v", err)
				}
				if _, err := discovery.WriteSnapshot(dataDir, origRun, []discovery.Record{
					{Shard: pubg.LiveShard, MatchID: "m1", Source: tc.snapshotSource, DiscoveredAt: t0},
				}); err != nil {
					t.Fatalf("write snapshot: %v", err)
				}
				task005WriteStoredMatrix(t, dataDir, task005BuildStoredMatrix(origRun, tc.matrixEvidence, tournament.LiveNotRun, tc.matrixScope, t0, func(m *tournament.Matrix) {
					m.Row(tournament.StepListing).Attempted, m.Row(tournament.StepListing).Succeeded = 1, 1
					m.Row(tournament.StepDetail).Attempted, m.Row(tournament.StepDetail).Succeeded = 1, 1
				}))

				counter := task005NewReqCounter()
				rep, err := tournament.Rerun(context.Background(), tournament.Options{
					DataDir: dataDir,
					RunID:   "contradict-rerun",
					Shard:   pubg.LiveShard,
					Collector: collector.Options{
						Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
							counter.Record(req)
							return nil, fmt.Errorf("contradictory origin rerun must not send GET: %s", req.URL.String())
						}),
						Clock: task005NewFakeClock(t0.Add(time.Minute)),
					},
				}, origRun)
				if err != nil {
					t.Fatalf("%s Rerun failed: %v", tc.name, err)
				}
				if counter.Total() != 0 || rep.Complete {
					t.Errorf("%s requests=%d complete=%v, want 0, false", tc.name, counter.Total(), rep.Complete)
				}
				task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceUnverified, tournament.LiveNotRun, tournament.ScopeOneMatch)
				if r := rep.Matrix.Row(tournament.StepListing); r.Reasons[tournament.ReasonEvidenceUnproven] != 1 {
					t.Errorf("%s StepListing = %+v, want evidence_unproven=1", tc.name, r)
				}
				if r := rep.Matrix.Row(tournament.StepDetail); r.Reasons[tournament.ReasonEvidenceUnproven] != 1 {
					t.Errorf("%s StepDetail = %+v, want evidence_unproven=1", tc.name, r)
				}
				if tc.seedPair {
					sources := task005ReadSources(t, dataDir, "contradict-rerun")
					if len(sources) != 1 || sources[0].TournamentID != nil || sources[0].TournamentPath != nil {
						t.Errorf("%s contradictory rerun must isolate tournament owner to nil, got %+v", tc.name, sources)
					}
				} else if r := rep.Matrix.Row(tournament.StepMatch); r.Requests != 0 || r.Reasons[pubg.ReasonRequestRefused] != 1 {
					t.Errorf("%s StepMatch = %+v, want requests=0 request_refused=1", tc.name, r)
				}
			})
		}
	})

	t.Run("per_row_matrix_discovery_evidence_contradictions", func(t *testing.T) {
		runEmptyCase := func(t *testing.T, origRun, rerunID, sidecarEv, matrixEv, liveVer, scope string, patch func(*tournament.Matrix)) (tournament.Report, int) {
			t.Helper()
			dataDir := t.TempDir()
			store := storage.New(dataDir)
			if err := store.SaveListing(origRun, sidecarEv, task005MakeListingJSON("t-empty"), t0); err != nil {
				t.Fatalf("save listing: %v", err)
			}
			if err := store.SaveDetail("t-empty", origRun, sidecarEv, task005MakeDetailJSON("t-empty"), t0, nil); err != nil {
				t.Fatalf("save detail: %v", err)
			}
			if _, err := discovery.WriteSnapshot(dataDir, origRun, nil); err != nil {
				t.Fatalf("write empty snapshot: %v", err)
			}
			task005WriteStoredMatrix(t, dataDir, task005BuildStoredMatrix(origRun, matrixEv, liveVer, scope, t0, func(m *tournament.Matrix) {
				for _, step := range []string{tournament.StepListing, tournament.StepDetail, tournament.StepRelationships} {
					r := m.Row(step)
					r.Attempted, r.Succeeded, r.Conclusion = 1, 1, tournament.Observed
				}
				m.Row(tournament.StepRelationships).Reasons[tournament.ReasonEmpty] = 1
				if patch != nil {
					patch(m)
				}
			}))

			counter := task005NewReqCounter()
			rep, err := tournament.Rerun(context.Background(), tournament.Options{
				DataDir: dataDir,
				RunID:   rerunID,
				Shard:   pubg.LiveShard,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						return nil, fmt.Errorf("per-row contradiction rerun must not send GET: %s", req.URL.String())
					}),
					Clock: task005NewFakeClock(t0.Add(time.Minute)),
				},
			}, origRun)
			if err != nil {
				t.Fatalf("%s Rerun failed: %v", rerunID, err)
			}
			return rep, counter.Total()
		}

		// 1) CR-005-04 primary case: empty live snapshot, both sidecars live,
		// ONLY StepDetail.Evidence in stored matrix changed to mock.
		t.Run("empty_live_snapshot_only_detail_row_mock", func(t *testing.T) {
			rep, gets := runEmptyCase(t, "live-detail-row-mock", "live-detail-row-mock-rerun",
				tournament.EvidenceLive, tournament.EvidenceLive, tournament.LiveSampleIncomplete, tournament.ScopeOneMatch,
				func(m *tournament.Matrix) {
					m.Row(tournament.StepDetail).Evidence = tournament.EvidenceMock
				},
			)
			if gets != 0 || rep.Complete || len(rep.Records) != 0 {
				t.Errorf("requests=%d complete=%v records=%d, want 0, false, 0", gets, rep.Complete, len(rep.Records))
			}
			task005LiveAssertMatrixEvidence(t, rep.Matrix, tournament.EvidenceLive, tournament.LiveNotRun, tournament.ScopeOneMatch, map[string]string{
				tournament.StepDetail:        tournament.EvidenceUnverified,
				tournament.StepRelationships: tournament.EvidenceUnverified,
				tournament.StepMatchIDs:      tournament.EvidenceUnverified,
			})
			if r := rep.Matrix.Row(tournament.StepListing); r.Requests != 0 || r.Reused != 1 || r.Conclusion != tournament.Observed {
				t.Errorf("StepListing = %+v, want requests=0 reused=1 observed", r)
			}
			if r := rep.Matrix.Row(tournament.StepDetail); r.Reused != 0 || r.Reasons[tournament.ReasonEvidenceUnproven] != 1 || r.Conclusion != tournament.Unknown {
				t.Errorf("StepDetail = %+v, want reused=0 evidence_unproven=1 unknown", r)
			}
			if r := rep.Matrix.Row(tournament.StepRelationships); r.Reused != 0 || r.Reasons[tournament.ReasonEvidenceUnproven] < 1 || r.Conclusion != tournament.Unknown {
				t.Errorf("StepRelationships = %+v, want reused=0 evidence_unproven>=1 unknown", r)
			}
			if r := rep.Matrix.Row(tournament.StepMatchIDs); r.Reused != 0 || r.Conclusion != tournament.Unknown {
				t.Errorf("StepMatchIDs = %+v, want reused=0 unknown", r)
			}
		})

		// 2) Boundary case: StepDetail row missing entirely from stored matrix.
		t.Run("empty_live_snapshot_missing_detail_row_in_matrix", func(t *testing.T) {
			rep, gets := runEmptyCase(t, "live-missing-detail-row", "live-missing-detail-row-rerun",
				tournament.EvidenceLive, tournament.EvidenceLive, tournament.LiveSampleIncomplete, tournament.ScopeOneMatch,
				func(m *tournament.Matrix) {
					kept := make([]tournament.Row, 0, len(m.Steps)-1)
					for _, row := range m.Steps {
						if row.Step != tournament.StepDetail {
							kept = append(kept, row)
						}
					}
					m.Steps = kept
				},
			)
			if gets != 0 || rep.Complete {
				t.Errorf("requests=%d complete=%v, want 0, false", gets, rep.Complete)
			}
			task005LiveAssertMatrixEvidence(t, rep.Matrix, tournament.EvidenceLive, tournament.LiveNotRun, tournament.ScopeOneMatch, map[string]string{
				tournament.StepDetail:        tournament.EvidenceUnverified,
				tournament.StepRelationships: tournament.EvidenceUnverified,
				tournament.StepMatchIDs:      tournament.EvidenceUnverified,
			})
			if r := rep.Matrix.Row(tournament.StepListing); r.Reused != 1 || r.Conclusion != tournament.Observed {
				t.Errorf("StepListing = %+v, want reused=1 observed", r)
			}
			if r := rep.Matrix.Row(tournament.StepDetail); r.Reused != 0 || r.Reasons[tournament.ReasonEvidenceUnproven] != 1 || r.Conclusion != tournament.Unknown {
				t.Errorf("StepDetail = %+v, want reused=0 evidence_unproven=1 unknown", r)
			}
			if r := rep.Matrix.Row(tournament.StepRelationships); r.Reused != 0 || r.Reasons[tournament.ReasonEvidenceUnproven] < 1 {
				t.Errorf("StepRelationships = %+v, want reused=0 evidence_unproven>=1", r)
			}
		})

		// 3) Dependent propagation: ONLY StepRelationships.Evidence changed to mock.
		t.Run("empty_live_snapshot_only_relationships_row_mock", func(t *testing.T) {
			rep, gets := runEmptyCase(t, "live-rel-row-mock", "live-rel-row-mock-rerun",
				tournament.EvidenceLive, tournament.EvidenceLive, tournament.LiveSampleIncomplete, tournament.ScopeOneMatch,
				func(m *tournament.Matrix) {
					m.Row(tournament.StepRelationships).Evidence = tournament.EvidenceMock
				},
			)
			if gets != 0 || rep.Complete {
				t.Errorf("requests=%d complete=%v, want 0, false", gets, rep.Complete)
			}
			task005LiveAssertMatrixEvidence(t, rep.Matrix, tournament.EvidenceLive, tournament.LiveNotRun, tournament.ScopeOneMatch, map[string]string{
				tournament.StepRelationships: tournament.EvidenceUnverified,
				tournament.StepMatchIDs:      tournament.EvidenceUnverified,
			})
			for _, step := range []string{tournament.StepListing, tournament.StepDetail} {
				if r := rep.Matrix.Row(step); r.Reused != 1 || r.Conclusion != tournament.Observed {
					t.Errorf("%s = %+v, want reused=1 observed", step, r)
				}
			}
			if r := rep.Matrix.Row(tournament.StepRelationships); r.Reasons[tournament.ReasonEvidenceUnproven] < 1 || r.Succeeded >= r.Attempted {
				t.Errorf("StepRelationships = %+v, want evidence_unproven>=1 and succeeded < attempted", r)
			}
		})

		// 4) Counterexample: ONLY StepListing.Evidence changed to mock while sidecars
		// and remaining 11 rows are live -> all 12 rows must downgrade to unverified.
		t.Run("empty_live_snapshot_only_listing_row_mock_downgrades_all", func(t *testing.T) {
			rep, gets := runEmptyCase(t, "live-listing-row-mock", "live-listing-row-mock-rerun",
				tournament.EvidenceLive, tournament.EvidenceLive, tournament.LiveSampleIncomplete, tournament.ScopeOneMatch,
				func(m *tournament.Matrix) {
					m.Row(tournament.StepListing).Evidence = tournament.EvidenceMock
				},
			)
			if gets != 0 || rep.Complete {
				t.Errorf("requests=%d complete=%v, want 0, false", gets, rep.Complete)
			}
			task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceUnverified, tournament.LiveNotRun, tournament.ScopeOneMatch)
			if r := rep.Matrix.Row(tournament.StepListing); r.Reused != 0 || r.Reasons[tournament.ReasonEvidenceUnproven] != 1 || r.Conclusion != tournament.Unknown {
				t.Errorf("StepListing = %+v, want reused=0 evidence_unproven=1 unknown", r)
			}
			if r := rep.Matrix.Row(tournament.StepDetail); r.Reused != 0 || r.Reasons[tournament.ReasonEvidenceUnproven] != 1 || r.Conclusion != tournament.Unknown {
				t.Errorf("StepDetail = %+v, want reused=0 evidence_unproven=1 unknown", r)
			}
		})

		// 5) Symmetric counterexample: mock origin with ONLY StepDetail.Evidence tampered to live.
		t.Run("empty_mock_snapshot_only_detail_row_live", func(t *testing.T) {
			rep, gets := runEmptyCase(t, "mock-detail-row-live", "mock-detail-row-live-rerun",
				tournament.EvidenceMock, tournament.EvidenceMock, tournament.LiveNotRun, "",
				func(m *tournament.Matrix) {
					m.Row(tournament.StepDetail).Evidence = tournament.EvidenceLive
				},
			)
			if gets != 0 || rep.Complete {
				t.Errorf("requests=%d complete=%v, want 0, false", gets, rep.Complete)
			}
			task005LiveAssertMatrixEvidence(t, rep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, "", map[string]string{
				tournament.StepDetail:        tournament.EvidenceUnverified,
				tournament.StepRelationships: tournament.EvidenceUnverified,
				tournament.StepMatchIDs:      tournament.EvidenceUnverified,
			})
			if r := rep.Matrix.Row(tournament.StepListing); r.Reused != 1 || r.Conclusion != tournament.Observed {
				t.Errorf("StepListing = %+v, want reused=1 observed", r)
			}
			if r := rep.Matrix.Row(tournament.StepDetail); r.Reused != 0 || r.Reasons[tournament.ReasonEvidenceUnproven] != 1 || r.Conclusion != tournament.Unknown {
				t.Errorf("StepDetail = %+v, want reused=0 evidence_unproven=1 unknown", r)
			}
		})

		// 6) Match-bearing live snapshot with valid Bronze pair & sources.jsonl:
		// ONLY StepDetail.Evidence changed to mock isolates tournament ownership to nil,
		// and ONLY StepMatchIDs.Evidence changed to mock downgrades match_ids and blocks complete.
		for _, tc := range []struct {
			name          string
			tamperStep    string
			wantOverrides map[string]string
			wantNullOwner bool
		}{
			{
				name:       "match_live_snapshot_only_detail_row_mock_isolates_owner",
				tamperStep: tournament.StepDetail,
				wantOverrides: map[string]string{
					tournament.StepDetail:        tournament.EvidenceUnverified,
					tournament.StepRelationships: tournament.EvidenceUnverified,
					tournament.StepMatchIDs:      tournament.EvidenceUnverified,
				},
				wantNullOwner: true,
			},
			{
				name:       "match_live_snapshot_only_match_ids_row_mock",
				tamperStep: tournament.StepMatchIDs,
				wantOverrides: map[string]string{
					tournament.StepMatchIDs: tournament.EvidenceUnverified,
				},
				wantNullOwner: false,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				manifestRaw := seedCompletePair(t, dataDir)
				store := storage.New(dataDir)
				origRun := "orig-" + tc.tamperStep

				if err := store.SaveListing(origRun, tournament.EvidenceLive, task005MakeListingJSON("t1"), t0); err != nil {
					t.Fatalf("save listing: %v", err)
				}
				if err := store.SaveDetail("t1", origRun, tournament.EvidenceLive, task005MakeDetailJSON("t1", "m1"), t0,
					[]storage.MatchKey{{Shard: pubg.LiveShard, MatchID: "m1"}}); err != nil {
					t.Fatalf("save detail: %v", err)
				}
				if _, err := discovery.WriteSnapshot(dataDir, origRun, []discovery.Record{
					{Shard: pubg.LiveShard, MatchID: "m1", Source: discovery.SourceTournamentLive, DiscoveredAt: t0},
				}); err != nil {
					t.Fatalf("write snapshot: %v", err)
				}
				task005WriteStoredMatrix(t, dataDir, task005BuildStoredMatrix(origRun, tournament.EvidenceLive, tournament.LiveSampleComplete, tournament.ScopeOneMatch, t0, func(m *tournament.Matrix) {
					for _, step := range []string{
						tournament.StepListing, tournament.StepDetail, tournament.StepRelationships,
						tournament.StepMatchIDs, tournament.StepMatch, tournament.StepAsset,
						tournament.StepTelemetry, tournament.StepMetadata,
					} {
						r := m.Row(step)
						r.Attempted, r.Succeeded, r.Conclusion = 1, 1, tournament.Observed
					}
					m.Row(tc.tamperStep).Evidence = tournament.EvidenceMock
				}))
				task005WriteStoredSourceLine(t, dataDir, origRun, "t1", "m1", storage.DigestOf(manifestRaw).SHA256, t0)

				counter := task005NewReqCounter()
				rerunID := "rerun-" + tc.tamperStep
				rep, err := tournament.Rerun(context.Background(), tournament.Options{
					DataDir: dataDir,
					RunID:   rerunID,
					Shard:   pubg.LiveShard,
					Collector: collector.Options{
						Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
							counter.Record(req)
							return nil, fmt.Errorf("unexpected GET: %s", req.URL.String())
						}),
						Clock: task005NewFakeClock(t0.Add(time.Minute)),
					},
				}, origRun)
				if err != nil {
					t.Fatalf("%s Rerun failed: %v", tc.name, err)
				}
				if counter.Total() != 0 || rep.Complete {
					t.Errorf("%s requests=%d complete=%v, want 0, false", tc.name, counter.Total(), rep.Complete)
				}
				task005LiveAssertMatrixEvidence(t, rep.Matrix, tournament.EvidenceLive, tournament.LiveNotRun, tournament.ScopeOneMatch, tc.wantOverrides)
				if r := rep.Matrix.Row(tournament.StepListing); r.Reused != 1 || r.Conclusion != tournament.Observed {
					t.Errorf("%s StepListing = %+v, want reused=1 observed", tc.name, r)
				}
				if r := rep.Matrix.Row(tournament.StepRelationships); r.Reasons[tournament.ReasonEvidenceUnproven] < 1 {
					t.Errorf("%s StepRelationships = %+v, want evidence_unproven>=1", tc.name, r)
				}
				sources := task005ReadSources(t, dataDir, rerunID)
				if len(sources) != 1 {
					t.Fatalf("%s sources len = %d, want 1", tc.name, len(sources))
				}
				if tc.wantNullOwner && (sources[0].TournamentID != nil || sources[0].TournamentPath != nil) {
					t.Errorf("%s disputed detail row must isolate owner to nil, got %+v", tc.name, sources[0])
				}
				gotManifest, err := store.Read(storage.Manifests, pubg.LiveShard, "m1")
				if err != nil || !bytes.Equal(gotManifest, manifestRaw) {
					t.Errorf("%s rerun altered existing Bronze manifest (err=%v)", tc.name, err)
				}
			})
		}
	})
}

// TestTask005AC4_LiveRateRedirectHostAndCredentialBoundaries verifies the
// strict live safety rails: 4-GET hard cap including retries, no live discovery
// retries, redirect refusal at every stage, telemetry CDN host allowlist,
// LiveTransport method/stage/auth guards, *http.Transport refusal, and
// echoed-key rejection.
func TestTask005AC4_LiveRateRedirectHostAndCredentialBoundaries(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 13, 30, 0, 0, time.UTC)

	t.Run("hard_cap_4_gets_including_retries_and_no_live_discovery_retry", func(t *testing.T) {
		// 1) Match 503 then 200 uses GETs #3 and #4 -> Telemetry is refused (total GETs == 4).
		t.Run("match_retry_exhausts_4_get_cap_before_telemetry", func(t *testing.T) {
			dataDir := t.TempDir()
			clock := task005NewFakeClock(t0)
			counter := task005NewReqCounter()
			telURL := "https://telemetry-cdn.pubg.com/bluehole-pubg/tournament/m1.json"
			var matchCalls atomic.Int32

			rep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
				DataDir:      dataDir,
				RunID:        "cap-match-retry",
				TournamentID: "t1",
				APIKey:       task005FakeAPIKey,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						switch req.URL.String() {
						case task005LiveListingURL:
							return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
						case task005LiveListingURL + "/t1":
							return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
						case task005LiveMatchBase + "m1":
							if matchCalls.Add(1) == 1 {
								return task005Resp(req, http.StatusServiceUnavailable, []byte("busy")), nil
							}
							return task005Resp(req, http.StatusOK, task005MakeMatchJSON(pubg.LiveShard, "m1", telURL)), nil
						default:
							return nil, fmt.Errorf("request exceeded 4-GET live cap: %s", req.URL.String())
						}
					}),
					Clock:  clock,
					Jitter: func() time.Duration { return 0 },
				},
			})
			if err != nil {
				t.Fatalf("match retry cap RunLive error: %v", err)
			}
			if counter.Total() != pubg.MaxLiveRequests || counter.Count(telURL) != 0 {
				t.Errorf("requests total=%d tel=%d, want %d, 0", counter.Total(), counter.Count(telURL), pubg.MaxLiveRequests)
			}
			if rep.Complete {
				t.Errorf("complete=true, want false")
			}
			task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
			if r := rep.Matrix.Row(tournament.StepMatch); r.Requests != 2 || r.HTTPStatus["503"] != 1 || r.HTTPStatus["200"] != 1 {
				t.Errorf("StepMatch = %+v, want requests=2 503=1 200=1", r)
			}
			if r := rep.Matrix.Row(tournament.StepTelemetry); r.Requests != 0 || r.Reasons[pubg.ReasonRequestRefused] != 1 {
				t.Errorf("StepTelemetry = %+v, want requests=0 request_refused=1", r)
			}
			if _, ok := storage.New(dataDir).Manifest(pubg.LiveShard, "m1"); ok {
				t.Errorf("refused telemetry must not publish a manifest")
			}
		})

		// 2) Listing 429 does not retry in scoped mode (1 GET, 0 sleeps).
		t.Run("listing_429_no_retry_or_sleep", func(t *testing.T) {
			dataDir := t.TempDir()
			clock := task005NewFakeClock(t0)
			counter := task005NewReqCounter()

			rep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
				DataDir:      dataDir,
				RunID:        "live-listing-429",
				TournamentID: "t1",
				APIKey:       task005FakeAPIKey,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						return task005Resp(req, http.StatusTooManyRequests, []byte("limit"), "Retry-After", "10"), nil
					}),
					Clock:  clock,
					Jitter: func() time.Duration { return 0 },
				},
			})
			if err != nil {
				t.Fatalf("listing 429 RunLive error: %v", err)
			}
			if counter.Total() != 1 || len(clock.Sleeps()) != 0 || rep.Complete {
				t.Errorf("listing 429 requests=%d sleeps=%v complete=%v, want 1, [], false",
					counter.Total(), clock.Sleeps(), rep.Complete)
			}
			task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
			if r := rep.Matrix.Row(tournament.StepListing); r.Requests != 1 || r.HTTPStatus["429"] != 1 || r.Reasons[pubg.ReasonRateLimited] != 1 {
				t.Errorf("StepListing = %+v", r)
			}
			if r := rep.Matrix.Row(tournament.StepQuota); r.HTTPStatus["429"] != 1 || r.Reasons[pubg.ReasonRateLimited] != 1 {
				t.Errorf("StepQuota = %+v", r)
			}
		})

		// 3) Detail 503 does not retry in scoped mode (2 GETs, 0 sleeps).
		t.Run("detail_503_no_retry_or_sleep", func(t *testing.T) {
			dataDir := t.TempDir()
			clock := task005NewFakeClock(t0)
			counter := task005NewReqCounter()

			rep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
				DataDir:      dataDir,
				RunID:        "live-detail-503",
				TournamentID: "t1",
				APIKey:       task005FakeAPIKey,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						if req.URL.String() == task005LiveListingURL {
							return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
						}
						return task005Resp(req, http.StatusServiceUnavailable, []byte("down")), nil
					}),
					Clock:  clock,
					Jitter: func() time.Duration { return 0 },
				},
			})
			if err != nil {
				t.Fatalf("detail 503 RunLive error: %v", err)
			}
			if counter.Total() != 2 || len(clock.Sleeps()) != 0 || rep.Complete {
				t.Errorf("detail 503 requests=%d sleeps=%v complete=%v, want 2, [], false",
					counter.Total(), clock.Sleeps(), rep.Complete)
			}
			task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
			if r := rep.Matrix.Row(tournament.StepDetail); r.Requests != 1 || r.HTTPStatus["503"] != 1 || r.Reasons["http_503"] != 1 {
				t.Errorf("StepDetail = %+v", r)
			}
		})

		// 4) Telemetry 503 on GET #4 -> retry blocked by 4-GET cap (total GETs == 4).
		t.Run("telemetry_503_retry_blocked_by_cap", func(t *testing.T) {
			dataDir := t.TempDir()
			clock := task005NewFakeClock(t0)
			counter := task005NewReqCounter()
			telURL := "https://telemetry-cdn.pubg.com/bluehole-pubg/tournament/m1.json"

			rep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
				DataDir:      dataDir,
				RunID:        "live-tel-503-cap",
				TournamentID: "t1",
				APIKey:       task005FakeAPIKey,
				Collector: collector.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						counter.Record(req)
						switch req.URL.String() {
						case task005LiveListingURL:
							return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
						case task005LiveListingURL + "/t1":
							return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
						case task005LiveMatchBase + "m1":
							return task005Resp(req, http.StatusOK, task005MakeMatchJSON(pubg.LiveShard, "m1", telURL)), nil
						case telURL:
							return task005Resp(req, http.StatusServiceUnavailable, []byte("down")), nil
						default:
							return nil, fmt.Errorf("unexpected URL: %s", req.URL.String())
						}
					}),
					Clock:  clock,
					Jitter: func() time.Duration { return 0 },
				},
			})
			if err != nil {
				t.Fatalf("telemetry 503 cap RunLive error: %v", err)
			}
			if counter.Total() != pubg.MaxLiveRequests || counter.Count(telURL) != 1 || rep.Complete {
				t.Errorf("telemetry 503 cap total=%d tel=%d complete=%v, want 4, 1, false",
					counter.Total(), counter.Count(telURL), rep.Complete)
			}
			task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
			if r := rep.Matrix.Row(tournament.StepTelemetry); r.Requests != 1 || r.HTTPStatus["503"] != 1 || r.Reasons[pubg.ReasonRequestRefused] != 1 {
				t.Errorf("StepTelemetry = %+v, want requests=1 503=1 request_refused=1", r)
			}
			if _, ok := storage.New(dataDir).Manifest(pubg.LiveShard, "m1"); ok {
				t.Errorf("failed telemetry must not publish a manifest")
			}
		})
	})

	t.Run("rejects_redirects_at_every_live_stage", func(t *testing.T) {
		telURL := "https://telemetry-cdn.pubg.com/bluehole-pubg/tournament/m1.json"
		redirectTarget := "https://telemetry-cdn.playbattlegrounds.com/redirected.json"

		for _, tc := range []struct {
			name     string
			step     string
			wantGETs int
		}{
			{"listing_redirect", tournament.StepListing, 1},
			{"detail_redirect", tournament.StepDetail, 2},
			{"match_redirect", tournament.StepMatch, 3},
			{"telemetry_redirect", tournament.StepTelemetry, 4},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				counter := task005NewReqCounter()

				rep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
					DataDir:      dataDir,
					RunID:        "live-" + tc.name,
					TournamentID: "t1",
					APIKey:       task005FakeAPIKey,
					Collector: collector.Options{
						Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
							counter.Record(req)
							switch req.URL.String() {
							case task005LiveListingURL:
								if tc.step == tournament.StepListing {
									return task005Resp(req, http.StatusFound, nil, "Location", redirectTarget), nil
								}
								return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
							case task005LiveListingURL + "/t1":
								if tc.step == tournament.StepDetail {
									return task005Resp(req, http.StatusFound, nil, "Location", redirectTarget), nil
								}
								return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
							case task005LiveMatchBase + "m1":
								if tc.step == tournament.StepMatch {
									return task005Resp(req, http.StatusFound, nil, "Location", redirectTarget), nil
								}
								return task005Resp(req, http.StatusOK, task005MakeMatchJSON(pubg.LiveShard, "m1", telURL)), nil
							case telURL:
								if tc.step == tournament.StepTelemetry {
									return task005Resp(req, http.StatusFound, nil, "Location", redirectTarget), nil
								}
								return task005Resp(req, http.StatusOK, task005MakeTelemetryJSON(10)), nil
							default:
								return nil, fmt.Errorf("redirect must never be followed to %s", req.URL.String())
							}
						}),
						Clock:  task005NewFakeClock(t0),
						Jitter: func() time.Duration { return 0 },
					},
				})
				if err != nil {
					t.Fatalf("%s RunLive error: %v", tc.name, err)
				}
				if counter.Total() != tc.wantGETs || counter.Count(redirectTarget) != 0 {
					t.Errorf("%s requests=%d redirect_hits=%d, want %d, 0", tc.name, counter.Total(), counter.Count(redirectTarget), tc.wantGETs)
				}
				if rep.Complete {
					t.Errorf("%s complete=true, want false", tc.name)
				}
				task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
				if r := rep.Matrix.Row(tc.step); r.Requests != 1 || r.HTTPStatus["302"] != 1 || r.Reasons[pubg.ReasonRedirectRefused] != 1 {
					t.Errorf("%s %s row = %+v, want requests=1 302=1 redirect_refused=1", tc.name, tc.step, r)
				}
			})
		}
	})

	t.Run("telemetry_cdn_host_allowlist_and_live_transport_guards", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			assetURL   string
			failStep   string
			wantReason string
		}{
			{"foreign_host", "https://evil.invalid/m1.json", tournament.StepTelemetry, pubg.ReasonRequestRefused},
			{"suffix_spoof", "https://telemetry-cdn.pubg.com.evil.invalid/m1.json", tournament.StepTelemetry, pubg.ReasonRequestRefused},
			{"subdomain_spoof", "https://sub.telemetry-cdn.pubg.com/m1.json", tournament.StepTelemetry, pubg.ReasonRequestRefused},
			{"non_default_port", "https://telemetry-cdn.pubg.com:8443/m1.json", tournament.StepTelemetry, pubg.ReasonRequestRefused},
			{"same_prefix_api_host_disallowed_live", task005LiveMatchBase + "m1/telemetry.json", tournament.StepTelemetry, pubg.ReasonRequestRefused},
			{"plain_http_scheme", "http://telemetry-cdn.pubg.com/m1.json", tournament.StepAsset, pubg.ReasonAssetURLInvalid},
			{"userinfo_in_url", "https://user@telemetry-cdn.pubg.com/m1.json", tournament.StepAsset, pubg.ReasonAssetURLInvalid},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				counter := task005NewReqCounter()

				rep, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
					DataDir:      dataDir,
					RunID:        "host-" + tc.name,
					TournamentID: "t1",
					APIKey:       task005FakeAPIKey,
					Collector: collector.Options{
						Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
							counter.Record(req)
							switch req.URL.String() {
							case task005LiveListingURL:
								return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
							case task005LiveListingURL + "/t1":
								return task005Resp(req, http.StatusOK, task005MakeDetailJSON("t1", "m1"), "X-RateLimit-Limit", "10"), nil
							case task005LiveMatchBase + "m1":
								return task005Resp(req, http.StatusOK, task005MakeMatchJSON(pubg.LiveShard, "m1", tc.assetURL)), nil
							default:
								return nil, fmt.Errorf("disallowed telemetry asset URL reached transport: %s", req.URL.String())
							}
						}),
						Clock: task005NewFakeClock(t0),
					},
				})
				if err != nil {
					t.Fatalf("%s RunLive error: %v", tc.name, err)
				}
				if counter.Total() != 3 || rep.Complete {
					t.Errorf("%s requests=%d complete=%v, want 3, false", tc.name, counter.Total(), rep.Complete)
				}
				task005LiveAssertAll12Steps(t, rep.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
				if r := rep.Matrix.Row(tc.failStep); r.Reasons[tc.wantReason] != 1 {
					t.Errorf("%s %s row = %+v, want %s=1", tc.name, tc.failStep, r, tc.wantReason)
				}
				if _, ok := storage.New(dataDir).Manifest(pubg.LiveShard, "m1"); ok {
					t.Errorf("%s must not publish a manifest", tc.name)
				}
			})
		}

		// Direct LiveTransport, NewLiveTournamentClient, and *http.Transport guard boundaries.
		t.Run("direct_live_transport_and_client_guards", func(t *testing.T) {
			// Injecting *http.Transport into RunLive is refused preflight with 0 files written (CR-005-02).
			netDir := t.TempDir()
			if _, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
				DataDir:      netDir,
				RunID:        "reject-http-transport",
				TournamentID: "t-sel",
				APIKey:       task005FakeAPIKey,
				Collector:    collector.Options{Transport: &http.Transport{}, Clock: task005NewFakeClock(t0)},
			}); err == nil {
				t.Errorf("RunLive accepted injected *http.Transport, want preflight refusal")
			}
			if entries, err := os.ReadDir(netDir); err != nil || len(entries) != 0 {
				t.Errorf("refused *http.Transport RunLive wrote entries %v (err=%v), want empty dir", entries, err)
			}

			innerCounter := task005NewReqCounter()
			inner := task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				innerCounter.Record(req)
				return task005Resp(req, http.StatusOK, task005MakeListingJSON("t-sel")), nil
			})

			if _, err := pubg.NewLiveTransport(inner, "../bad"); err == nil {
				t.Errorf("NewLiveTransport accepted unsafe tournament ID")
			}
			if _, err := pubg.NewLiveTournamentClient(task005FakeAPIKey, pubg.Options{Transport: inner}); err == nil {
				t.Errorf("NewLiveTournamentClient accepted non-LiveTransport")
			}

			lt, err := pubg.NewLiveTransport(inner, "t-sel")
			if err != nil {
				t.Fatalf("NewLiveTransport: %v", err)
			}

			// Untagged request without package stage context is refused.
			untagged, _ := http.NewRequest(http.MethodGet, task005LiveListingURL, nil)
			untagged.Header.Set("Authorization", "Bearer "+task005FakeAPIKey)
			if _, err := lt.RoundTrip(untagged); !errors.Is(err, pubg.ErrRequestRefused) {
				t.Errorf("untagged request err = %v, want ErrRequestRefused", err)
			}

			// Mutated POST and unauthenticated listing requests are refused.
			for _, mutate := range []struct {
				name string
				fn   func(*http.Request)
			}{
				{"post_listing", func(r *http.Request) { r.Method = http.MethodPost }},
				{"unauthed_listing", func(r *http.Request) { r.Header.Del("Authorization") }},
			} {
				mutClient, err := pubg.NewTournamentClient(task005FakeAPIKey, pubg.LiveRoutes(), pubg.Options{
					Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						clone := req.Clone(req.Context())
						mutate.fn(clone)
						return lt.RoundTrip(clone)
					}),
				})
				if err != nil {
					t.Fatalf("%s client setup: %v", mutate.name, err)
				}
				_, _, err = mutClient.List(context.Background())
				var pe *pubg.Error
				if !errors.As(err, &pe) || pe.Reason != pubg.ReasonRequestRefused {
					t.Errorf("%s err = %v, want request_refused", mutate.name, err)
				}
			}

			// Wrong tournament detail ID is refused.
			liveClient, err := pubg.NewLiveTournamentClient(task005FakeAPIKey, pubg.Options{Transport: lt})
			if err != nil {
				t.Fatalf("NewLiveTournamentClient: %v", err)
			}
			if _, _, _, err := liveClient.Detail(context.Background(), "t-other"); err == nil {
				t.Errorf("Detail(t-other) succeeded, want request_refused")
			} else {
				var pe *pubg.Error
				if !errors.As(err, &pe) || pe.Reason != pubg.ReasonRequestRefused {
					t.Errorf("Detail(t-other) err = %v, want request_refused", err)
				}
			}

			// Wrong shard match, match with query/auth, and telemetry with auth are refused.
			steamClient := pubg.NewClient(pubg.Options{Transport: lt})
			if _, _, err := steamClient.Match(context.Background(), "steam", "m1"); err == nil {
				t.Errorf("Match(steam) succeeded on LiveTransport, want request_refused")
			}
			authInjectClient := pubg.NewClient(pubg.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					clone := req.Clone(req.Context())
					clone.Header.Set("Authorization", "Bearer "+task005FakeAPIKey)
					return lt.RoundTrip(clone)
				}),
			})
			if _, _, err := authInjectClient.Match(context.Background(), pubg.LiveShard, "m1"); err == nil {
				t.Errorf("keyed Match succeeded on LiveTransport, want request_refused")
			}
			if _, err := authInjectClient.Telemetry(context.Background(), "https://telemetry-cdn.pubg.com/m1.json"); err == nil {
				t.Errorf("keyed Telemetry succeeded on LiveTransport, want request_refused")
			}
			queryInjectClient := pubg.NewClient(pubg.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					clone := req.Clone(req.Context())
					clone.URL.RawQuery = "extra=1"
					return lt.RoundTrip(clone)
				}),
			})
			if _, _, err := queryInjectClient.Match(context.Background(), pubg.LiveShard, "m1"); err == nil {
				t.Errorf("Match with query string succeeded on LiveTransport, want request_refused")
			}
			if innerCounter.Total() != 0 {
				t.Errorf("refused guard requests leaked %d calls to inner transport, want 0", innerCounter.Total())
			}

			// Budget hard cap: 4 allowed calls pass, 5th is refused before inner transport.
			for i := 0; i < pubg.MaxLiveRequests; i++ {
				if _, _, err := liveClient.List(context.Background()); err != nil {
					t.Fatalf("allowed call %d failed: %v", i+1, err)
				}
			}
			_, _, err = liveClient.List(context.Background())
			var pe *pubg.Error
			if !errors.As(err, &pe) || pe.Reason != pubg.ReasonRequestRefused {
				t.Errorf("5th live call err = %v, want request_refused", err)
			}
			if innerCounter.Total() != pubg.MaxLiveRequests {
				t.Errorf("inner transport received %d calls, want hard cap %d", innerCounter.Total(), pubg.MaxLiveRequests)
			}
		})
	})

	t.Run("echoed_api_key_rejected_before_writing_live_artifacts", func(t *testing.T) {
		// 1) Plain key echoed in listing response.
		dataDir1 := t.TempDir()
		rep1, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
			DataDir:      dataDir1,
			RunID:        "live-echo-listing",
			TournamentID: "t1",
			APIKey:       task005FakeAPIKey,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					body := []byte(fmt.Sprintf(`{"data":[{"type":"tournament","id":"t1"}],"note":%q}`, task005FakeAPIKey))
					return task005Resp(req, http.StatusOK, body, "X-RateLimit-Limit", "10"), nil
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("echoed listing RunLive error: %v", err)
		}
		if rep1.Complete || rep1.Matrix.Row(tournament.StepListing).Reasons[pubg.ReasonInvalidSchema] != 1 {
			t.Errorf("echoed listing complete=%v reasons=%+v", rep1.Complete, rep1.Matrix.Row(tournament.StepListing).Reasons)
		}
		task005LiveAssertAll12Steps(t, rep1.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
		if _, err := os.Stat(filepath.Join(dataDir1, "bronze", "tournaments", "listings", "live-echo-listing.json")); !os.IsNotExist(err) {
			t.Errorf("echoed-key listing must not be written to disk")
		}
		task005AssertNoSecretsInDir(t, dataDir1, []string{task005FakeAPIKey}, nil)

		// 2) Unicode-escaped key echoed in detail response.
		dataDir2 := t.TempDir()
		escapedKey := strings.Replace(task005FakeAPIKey, "S", `\u0053`, 1)
		rep2, err := tournament.RunLive(context.Background(), tournament.LiveOptions{
			DataDir:      dataDir2,
			RunID:        "live-echo-detail",
			TournamentID: "t1",
			APIKey:       task005FakeAPIKey,
			Collector: collector.Options{
				Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					if req.URL.String() == task005LiveListingURL {
						return task005Resp(req, http.StatusOK, task005MakeListingJSON("t1"), "X-RateLimit-Limit", "10"), nil
					}
					body := []byte(fmt.Sprintf(`{"data":{"type":"tournament","id":"t1","relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}},"meta":{"note":"%s"}}`, escapedKey))
					return task005Resp(req, http.StatusOK, body, "X-RateLimit-Limit", "10"), nil
				}),
				Clock: task005NewFakeClock(t0),
			},
		})
		if err != nil {
			t.Fatalf("echoed detail RunLive error: %v", err)
		}
		if rep2.Complete || rep2.Matrix.Row(tournament.StepDetail).Reasons[pubg.ReasonInvalidSchema] != 1 {
			t.Errorf("echoed detail complete=%v reasons=%+v", rep2.Complete, rep2.Matrix.Row(tournament.StepDetail).Reasons)
		}
		task005LiveAssertAll12Steps(t, rep2.Matrix, tournament.EvidenceMock, tournament.LiveNotRun, tournament.ScopeOneMatch)
		if _, err := os.Stat(filepath.Join(dataDir2, "bronze", "tournaments", "details", "t1", "live-echo-detail.json")); !os.IsNotExist(err) {
			t.Errorf("echoed-key detail must not be written to disk")
		}
		task005AssertNoSecretsInDir(t, dataDir2, []string{task005FakeAPIKey, escapedKey}, nil)
	})
}

// TestTask005AC4_OptInLiveCLIAndSteamIsolation verifies the opt-in CLI
// `collector tournaments --live --tournament-id ID --run-id ID --data-dir DIR`
// completely offline via a loopback proxy trap: strict flag/key/run-ID
// validation, rejection of arbitrary routes, bounded failure with zero
// credential/ID/URL leakage, and preservation of Steam data.
func TestTask005AC4_OptInLiveCLIAndSteamIsolation(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 14, 0, 0, 0, time.UTC)

	t.Run("cli_usage_preflight_and_no_arbitrary_routes", func(t *testing.T) {
		tmp := t.TempDir()
		badKey := "SYNTH KEY WITH SPACE"
		unsafeTID := "../SECRET_TID_404"

		// Usage errors -> exit 2, 0 proxy hits, no secret/ID echo.
		for _, tc := range []struct {
			name      string
			args      []string
			forbidden []string
		}{
			{
				name: "tournament_id_without_live",
				args: []string{"tournaments", "--tournament-id", "t1", "--run-id", "u1", "--data-dir", filepath.Join(tmp, "d1")},
			},
			{
				name: "live_without_tournament_id",
				args: []string{"tournaments", "--live", "--run-id", "u2", "--data-dir", filepath.Join(tmp, "d2")},
			},
			{
				name:      "live_unsafe_tournament_id",
				args:      []string{"tournaments", "--live", "--tournament-id", unsafeTID, "--run-id", "u3", "--data-dir", filepath.Join(tmp, "d3")},
				forbidden: []string{"SECRET_TID_404"},
			},
			{
				name: "reject_arbitrary_live_route_flag",
				args: []string{"tournaments", "--live", "--tournament-id", "t1", "--listing-url", "https://evil.invalid", "--run-id", "u4", "--data-dir", filepath.Join(tmp, "d4")},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				env, hits := task005StartProxyTrap(t, "PUBG_API_KEY="+task005FakeAPIKey)
				res := runCollector(t, tmp, env, tc.args...)
				if res.ExitCode != 2 || hits() != 0 {
					t.Errorf("%s exit=%d hits=%d stdout=%q stderr=%q, want exit=2 hits=0",
						tc.name, res.ExitCode, hits(), res.Stdout, res.Stderr)
				}
				combined := res.Stdout + "\n" + res.Stderr
				if strings.Contains(combined, task005FakeAPIKey) {
					t.Errorf("%s leaked PUBG_API_KEY", tc.name)
				}
				for _, s := range tc.forbidden {
					if strings.Contains(combined, s) {
						t.Errorf("%s leaked forbidden value %q in output: %q", tc.name, s, combined)
					}
				}
			})
		}

		// Config/preflight failures -> exit 1, 0 proxy hits, no matrix written.
		for _, tc := range []struct {
			name string
			env  []string
			run  string
		}{
			{"missing_api_key", nil, "preflight-nokey"},
			{"invalid_api_key_whitespace", []string{"PUBG_API_KEY=" + badKey}, "preflight-badkey"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := filepath.Join(tmp, tc.run)
				env, hits := task005StartProxyTrap(t, tc.env...)
				res := runCollector(t, tmp, env,
					"tournaments", "--live", "--tournament-id", "t1", "--run-id", tc.run, "--data-dir", dataDir,
				)
				if res.ExitCode != 1 || hits() != 0 {
					t.Errorf("%s exit=%d hits=%d stderr=%q, want exit=1 hits=0", tc.name, res.ExitCode, hits(), res.Stderr)
				}
				if strings.Contains(res.Stdout+res.Stderr, badKey) {
					t.Errorf("%s leaked invalid API key in output", tc.name)
				}
				if _, err := os.Stat(tournament.MatrixPath(dataDir, tc.run)); !os.IsNotExist(err) {
					t.Errorf("%s must not write capability.json when refused preflight", tc.name)
				}
			})
		}

		// Duplicate run ID -> exit 1, 0 proxy hits, preserves prior run files.
		t.Run("duplicate_run_id_refused_preflight", func(t *testing.T) {
			dataDir := filepath.Join(tmp, "dup-live-data")
			existingSnap, err := discovery.WriteSnapshot(dataDir, "dup-run", nil)
			if err != nil {
				t.Fatalf("seed existing run: %v", err)
			}
			env, hits := task005StartProxyTrap(t, "PUBG_API_KEY="+task005FakeAPIKey)
			res := runCollector(t, tmp, env,
				"tournaments", "--live", "--tournament-id", "t1", "--run-id", "dup-run", "--data-dir", dataDir,
			)
			if res.ExitCode != 1 || hits() != 0 {
				t.Errorf("duplicate run exit=%d hits=%d stderr=%q, want 1, 0", res.ExitCode, hits(), res.Stderr)
			}
			if _, err := os.Stat(existingSnap); err != nil {
				t.Errorf("existing snapshot disturbed: %v", err)
			}
			if _, err := os.Stat(tournament.MatrixPath(dataDir, "dup-run")); !os.IsNotExist(err) {
				t.Errorf("duplicate run wrote capability.json into existing run")
			}
		})
	})

	t.Run("cli_live_failure_bounded_redacted_and_preserves_steam", func(t *testing.T) {
		dataDir := t.TempDir()
		steamTel := "https://cdn.invalid/steam/s-keep"
		steamMatchBody := task005MakeMatchJSON("steam", "s-keep", steamTel)
		steamTelBody := task005MakeTelemetryJSON(27)

		// Seed a complete Steam pair and snapshot first.
		steamRecs := []discovery.Record{
			{Shard: "steam", MatchID: "s-keep", Source: discovery.SourceSamplesFile, DiscoveredAt: t0},
		}
		steamSnap, err := discovery.WriteSnapshot(dataDir, "steam-baseline", steamRecs)
		if err != nil {
			t.Fatalf("write steam snapshot: %v", err)
		}
		steamRep, err := collector.Run(context.Background(), steamRecs, dataDir, "steam-baseline", collector.Options{
			Transport: task005RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				switch req.URL.String() {
				case "https://api.pubg.com/shards/steam/matches/s-keep":
					return task005Resp(req, http.StatusOK, steamMatchBody), nil
				case steamTel:
					return task005Resp(req, http.StatusOK, steamTelBody), nil
				default:
					return nil, fmt.Errorf("unexpected Steam seed URL: %s", req.URL.String())
				}
			}),
			Clock: task005NewFakeClock(t0),
		})
		if err != nil || steamRep.Summary.Complete != 1 {
			t.Fatalf("seed Steam pair failed: err=%v summary=%+v", err, steamRep.Summary)
		}

		// Execute opt-in live CLI against loopback proxy trap (never touches real network).
		const secretTID = "SECRET-TID-777"
		env, hits := task005StartProxyTrap(t, "PUBG_API_KEY="+task005FakeAPIKey)
		res := runCollector(t, dataDir, env,
			"tournaments", "--live", "--tournament-id", secretTID, "--run-id", "live-trap-fail", "--data-dir", dataDir,
		)
		if res.ExitCode != 1 {
			t.Errorf("trapped live CLI exit = %d, want 1; stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
		}
		if hits() > 1 {
			t.Errorf("trapped live CLI attempted %d proxy connections, want <= 1 (no listing retry)", hits())
		}

		combined := res.Stdout + "\n" + res.Stderr
		for _, secret := range []string{task005FakeAPIKey, secretTID, "api.pubg.com"} {
			if strings.Contains(combined, secret) {
				t.Errorf("trapped live CLI leaked %q in output: %q", secret, combined)
			}
		}

		m := task005ReadMatrix(t, dataDir, "live-trap-fail")
		task005LiveAssertAll12Steps(t, m, tournament.EvidenceLive, tournament.LiveSampleIncomplete, tournament.ScopeOneMatch)
		if r := m.Row(tournament.StepListing); r.Requests != 1 || r.HTTPStatus["no_response"] != 1 || r.Conclusion != tournament.Unknown {
			t.Errorf("trapped live listing row = %+v, want requests=1 no_response=1 unknown", r)
		}
		task005AssertNoSecretsInDir(t, dataDir, []string{task005FakeAPIKey, secretTID}, nil)

		// Existing Steam Bronze data and 0-GET rerun remain completely intact.
		task005AssertManifestValid(t, dataDir, "steam", "s-keep", steamMatchBody, steamTelBody)
		steamEnv, steamHits := task005StartProxyTrap(t)
		steamRes := runCollector(t, dataDir, steamEnv,
			"collect", "--snapshot", steamSnap, "--data-dir", dataDir, "--run-id", "steam-after-live-fail",
		)
		if steamRes.ExitCode != 0 || steamHits() != 0 {
			t.Fatalf("Steam rerun after failed live CLI exit=%d hits=%d stderr=%q",
				steamRes.ExitCode, steamHits(), steamRes.Stderr)
		}
		var sum collector.Summary
		rawSum, err := os.ReadFile(collector.SummaryPath(dataDir, "steam-after-live-fail"))
		if err != nil || json.Unmarshal(rawSum, &sum) != nil {
			t.Fatalf("read Steam rerun summary: %v", err)
		}
		if sum.UniqueIDs != 1 || sum.Skipped != 1 || sum.Attempted != 0 {
			t.Errorf("Steam rerun summary = %+v, want 1 skipped, 0 attempted", sum)
		}
	})
}
