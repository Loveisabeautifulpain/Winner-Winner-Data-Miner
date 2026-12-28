package tournament

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/collector"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

const (
	testKey    = "synthetic-tournament-key"
	listingURL = "https://mock.invalid/listing"
	detailURL  = "https://mock.invalid/detail/"
	matchesURL = "https://api.pubg.com/shards/tournament/matches/"
	steamURL   = "https://api.pubg.com/shards/steam/matches/"
	assetURL   = "https://assets.invalid/"
	signature  = "?sig=SIGNEDSECRET"
)

var epoch = time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	sleeps int
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sleeps++
	c.now = c.now.Add(max(d, 0))
	return nil
}

type answer struct {
	status int // 0 means 200
	body   string
	header http.Header
}

// mock answers by URL without the query and gives 404 for anything else.
type mock struct {
	t       *testing.T
	answers map[string]answer
	mu      sync.Mutex
	count   map[string]int
	total   int
}

func (m *mock) RoundTrip(req *http.Request) (*http.Response, error) {
	url, _, _ := strings.Cut(req.URL.String(), "?")
	m.mu.Lock()
	m.count[url]++
	m.total++
	m.mu.Unlock()
	want := ""
	if strings.HasPrefix(url, "https://mock.invalid/") {
		want = "Bearer " + testKey
	}
	if req.Header.Get("Authorization") != want {
		m.t.Errorf("wrong Authorization for %s", url)
	}
	a, ok := m.answers[url]
	if !ok {
		a.status = http.StatusNotFound
	}
	if a.status == 0 {
		a.status = http.StatusOK
	}
	if a.header == nil {
		a.header = http.Header{}
	}
	return &http.Response{StatusCode: a.status, Header: a.header, ContentLength: -1, Body: io.NopCloser(strings.NewReader(a.body)), Request: req}, nil
}

func listing(ids ...string) answer {
	var items []string
	for _, id := range ids {
		items = append(items, `{"type":"tournament","id":"`+id+`"}`)
	}
	return answer{body: `{"data":[` + strings.Join(items, ",") + `]}`}
}

func detail(id string, matches ...string) answer {
	var items []string
	for _, m := range matches {
		items = append(items, `{"type":"match","id":"`+m+`"}`)
	}
	return answer{body: `{"data":{"type":"tournament","id":"` + id + `","relationships":{"matches":{"data":[` + strings.Join(items, ",") + `]}}}}`}
}

func match(id string) answer {
	return answer{body: `{"data":{"type":"match","id":"` + id + `","attributes":{"createdAt":"2026-12-01T00:00:00Z","duration":1800,"gameMode":"squad-fpp","mapName":"Example"},"relationships":{"assets":{"data":[{"type":"asset","id":"a"}]}}},"included":[{"type":"asset","id":"a","attributes":{"URL":"` + assetURL + id + signature + `"}}]}`}
}

func telemetry() answer {
	return answer{body: `[{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"}]`}
}

// f005 is fixture F005: a repeated tournament ID and a match linked twice.
// Steam match s1 is there for the fallback.
func f005(t *testing.T) *mock {
	return &mock{t: t, count: map[string]int{}, answers: map[string]answer{
		listingURL:        listing("t1", "t1"),
		detailURL + "t1":  detail("t1", "m1", "m1"),
		matchesURL + "m1": match("m1"),
		assetURL + "m1":   telemetry(),
		steamURL + "s1":   match("s1"),
		assetURL + "s1":   telemetry(),
	}}
}

func options(data, runID string, m *mock) Options {
	return Options{
		DataDir: data, RunID: runID, Shard: "tournament", APIKey: testKey,
		Routes: pubg.TournamentRoutes{Listing: listingURL, Detail: func(id string) string { return detailURL + id }},
		Collector: collector.Options{
			Transport: m, Clock: &fakeClock{now: epoch}, Jitter: func() time.Duration { return 0 },
		},
	}
}

func steamRecords() []discovery.Record {
	return discovery.BuildRecords("steam", discovery.SourceSamplesFile, []string{"s1"}, epoch.Add(-time.Hour))
}

func read(t *testing.T, parts ...string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(parts...))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func readSources(t *testing.T, data, runID string) (sources []Source) {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(read(t, storage.SourcesPath(data, runID))))
	for {
		var s Source
		if err := dec.Decode(&s); errors.Is(err, io.EOF) {
			return sources
		} else if err != nil {
			t.Fatal(err)
		}
		sources = append(sources, s)
	}
}

// wantRows checks the file as well as the report: every step has one row, and
// neither secrets nor IDs are in it.
func wantRows(t *testing.T, data string, report Report, want map[string]string) {
	t.Helper()
	raw := read(t, MatrixPath(data, report.Matrix.RunID))
	var stored Matrix
	if err := json.Unmarshal([]byte(raw), &stored); err != nil {
		t.Fatal(err)
	}
	if len(stored.Steps) != len(allSteps) || stored.LiveVerification != "NOT_RUN" {
		t.Errorf("%d steps, live %q", len(stored.Steps), stored.LiveVerification)
	}
	for _, secret := range []string{testKey, "SIGNEDSECRET", ".invalid", `"t1"`, `"m1"`} {
		if strings.Contains(raw, secret) {
			t.Errorf("matrix contains %q", secret)
		}
	}
	for step, conclusion := range want {
		if row := stored.Row(step); row == nil || row.Conclusion != conclusion || row.Evidence != EvidenceMock {
			t.Errorf("%s: %+v, want %s", step, row, conclusion)
		}
	}
}

func TestFullBranchAndRerun(t *testing.T) {
	data, m := t.TempDir(), f005(t)
	report, err := Run(context.Background(), options(data, "r1", m))
	if err != nil || !report.Complete {
		t.Fatalf("complete %v, err %v, matrix %+v", report.Complete, err, report.Matrix)
	}
	if m.total != 4 {
		t.Errorf("%d requests, want listing, detail, match and telemetry once: %v", m.total, m.count)
	}
	if len(report.Records) != 1 || report.Tournament.Summary.Complete != 1 {
		t.Errorf("records %v, summary %+v", report.Records, report.Tournament.Summary)
	}
	if ids := read(t, data, "runs", "r1", "ids.jsonl"); strings.Count(ids, "\n") != 1 || !strings.Contains(ids, discovery.SourceTournamentMock) {
		t.Errorf("snapshot:\n%s", ids)
	}
	wantRows(t, data, report, map[string]string{
		StepListing: Observed, StepDetail: Observed, StepRelationships: Observed, StepMatchIDs: Observed,
		StepMatch: Observed, StepAsset: Observed, StepTelemetry: Observed, StepRetention: Unknown,
		StepPermission: Observed, StepQuota: Unknown, StepSchema: Observed, StepMetadata: Observed,
	})
	if row := report.Matrix.Row(StepMatchIDs); row.Attempted != 2 || row.Succeeded != 1 {
		t.Errorf("match_ids: %+v", row)
	}
	if _, ok := storage.New(data).Manifest("tournament", "m1"); !ok {
		t.Error("no valid manifest")
	}
	if got := read(t, data, "bronze", "tournaments", "listings", "r1.json"); got != m.answers[listingURL].body {
		t.Errorf("listing changed: %s", got)
	}
	manifest := read(t, data, "bronze", "manifests", "tournament", "m1.json")
	sources := readSources(t, data, "r1")
	if len(sources) != 1 || sources[0].TournamentID == nil || *sources[0].TournamentID != "t1" ||
		sources[0].SourceType != "tournament" || sources[0].ManifestSHA256 != storage.DigestOf([]byte(manifest)).SHA256 {
		t.Fatalf("sources: %+v", sources)
	}
	if got := read(t, data, filepath.FromSlash(*sources[0].TournamentPath)); got != m.answers[detailURL+"t1"].body {
		t.Errorf("detail changed: %s", got)
	}

	sent := m.total
	again, err := Rerun(context.Background(), options(data, "r2", m), "r1")
	if err != nil || m.total != sent {
		t.Fatalf("rerun sent %d requests, err %v", m.total-sent, err)
	}
	if s := again.Tournament.Summary; s.Skipped != 1 || s.Complete != 0 {
		t.Errorf("rerun summary: %+v", s)
	}
	if row := again.Matrix.Row(StepMatch); row.Requests != 0 || row.Reused != 1 {
		t.Errorf("rerun match row: %+v", row)
	}
	if sources := readSources(t, data, "r2"); len(sources) != 1 || sources[0].TournamentID == nil || *sources[0].TournamentID != "t1" {
		t.Errorf("rerun sources: %+v", sources)
	}
	if after := read(t, data, "bronze", "manifests", "tournament", "m1.json"); after != manifest {
		t.Error("rerun changed the manifest")
	}
}

func TestMissingBranchKeepsSteam(t *testing.T) {
	limited := answer{status: 429, header: http.Header{"Retry-After": {"5"}}}
	for name, tt := range map[string]struct {
		change     map[string]answer
		step       string
		reason     string
		conclusion string
		requests   map[string]int
		ids        int
	}{
		"listing 401":     {map[string]answer{listingURL: {status: 401, body: testKey}}, StepListing, pubg.ReasonUnauthorized, Unknown, map[string]int{listingURL: 1}, 0},
		"listing 404":     {map[string]answer{listingURL: {status: 404}}, StepListing, "http_404", Unsupported, map[string]int{listingURL: 1}, 0},
		"listing 429":     {map[string]answer{listingURL: limited}, StepListing, pubg.ReasonRateLimited, Unknown, map[string]int{listingURL: 3}, 0},
		"listing 500":     {map[string]answer{listingURL: {status: 500}}, StepListing, "http_500", Unknown, map[string]int{listingURL: 3}, 0},
		"listing empty":   {map[string]answer{listingURL: listing()}, StepDetail, ReasonNotReached, Unknown, map[string]int{listingURL: 1}, 0},
		"detail 401":      {map[string]answer{detailURL + "t1": {status: 401}}, StepDetail, pubg.ReasonUnauthorized, Unknown, map[string]int{detailURL + "t1": 1}, 0},
		"one detail 404":  {map[string]answer{detailURL + "t1": {status: 404}}, StepDetail, "http_404", Unknown, map[string]int{detailURL + "t1": 1}, 0},
		"detail 429":      {map[string]answer{listingURL: listing("t1", "t2"), detailURL + "t1": limited}, StepDetail, ReasonNotTried, Unknown, map[string]int{detailURL + "t1": 3, detailURL + "t2": 0}, 0},
		"no relationship": {map[string]answer{detailURL + "t1": {body: `{"data":{"type":"tournament","id":"t1"}}`}}, StepRelationships, ReasonFieldMissing, Unknown, nil, 0},
		"empty relations": {map[string]answer{detailURL + "t1": detail("t1")}, StepMatch, ReasonNotReached, Unknown, nil, 0},
		"match 404":       {map[string]answer{matchesURL + "m1": {status: 404}}, StepMatch, pubg.ReasonUnavailable, Unknown, map[string]int{matchesURL + "m1": 1}, 1},
		"no asset":        {map[string]answer{matchesURL + "m1": {body: `{"data":{"type":"match","id":"m1"}}`}}, StepAsset, pubg.ReasonAssetMissing, Unknown, map[string]int{matchesURL + "m1": 1}, 1},
		"asset 404":       {map[string]answer{assetURL + "m1": {status: 404}}, StepTelemetry, "http_404", Unknown, map[string]int{assetURL + "m1": 1}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			data, m := t.TempDir(), f005(t)
			for url, a := range tt.change {
				m.answers[url] = a
			}
			opts := options(data, "r1", m)
			opts.Steam = steamRecords()
			report, err := Run(context.Background(), opts)
			if err != nil || report.Complete {
				t.Fatalf("complete %v, err %v", report.Complete, err)
			}
			wantRows(t, data, report, map[string]string{tt.step: tt.conclusion})
			if row := report.Matrix.Row(tt.step); row.Reasons[tt.reason] != 1 {
				t.Errorf("row %+v, want reason %s", row, tt.reason)
			}
			for url, want := range tt.requests {
				if m.count[url] != want {
					t.Errorf("%d requests to %s, want %d", m.count[url], url, want)
				}
			}
			if ids := read(t, data, "runs", "r1", "ids.jsonl"); strings.Count(ids, "\n") != tt.ids {
				t.Errorf("want %d IDs, got:\n%s", tt.ids, ids)
			}
			if _, ok := storage.New(data).Manifest("tournament", "m1"); ok {
				t.Error("missing data got a manifest")
			}

			if report.Steam.Summary.Complete != 1 {
				t.Errorf("Steam: %+v", report.Steam.Summary)
			}
			records, err := discovery.ParseSnapshot([]byte(read(t, data, "runs", "r1"+SteamSuffix, "ids.jsonl")))
			if err != nil || !reflect.DeepEqual(records, opts.Steam) {
				t.Errorf("Steam snapshot changed: %v, %v", records, err)
			}
			sources := readSources(t, data, "r1")
			if len(sources) != 1 || sources[0].SourceType != "steam" || sources[0].DiscoveryMethod != "samples" ||
				sources[0].TournamentID != nil || sources[0].TournamentPath != nil {
				t.Errorf("sources: %+v", sources)
			}
		})
	}
}

func TestRetryThenSuccess(t *testing.T) {
	data, m := t.TempDir(), f005(t)
	opts := options(data, "r1", m)
	calls := 0
	opts.Collector.Transport = transportFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.String() == listingURL {
			if calls++; calls == 1 {
				return &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {"5"}}, Body: http.NoBody, Request: req}, nil
			}
		}
		return m.RoundTrip(req)
	})
	report, err := Run(context.Background(), opts)
	row := report.Matrix.Row(StepListing)
	if err != nil || !report.Complete || row.Requests != 2 || row.HTTPStatus["429"] != 1 || row.HTTPStatus["200"] != 1 {
		t.Errorf("complete %v, err %v, listing %+v", report.Complete, err, row)
	}
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestConflictingTournaments(t *testing.T) {
	data, m := t.TempDir(), f005(t)
	m.answers[listingURL] = listing("t1", "t2")
	m.answers[detailURL+"t2"] = detail("t2", "m1")
	report, err := Run(context.Background(), options(data, "r1", m))
	if err != nil || !reflect.DeepEqual(report.Conflicts, []string{"m1"}) || m.count[matchesURL+"m1"] != 1 {
		t.Fatalf("conflicts %v, err %v, requests %v", report.Conflicts, err, m.count)
	}
	if sources := readSources(t, data, "r1"); len(sources) != 1 || sources[0].TournamentID != nil {
		t.Errorf("sources: %+v", sources)
	}
}

func TestQuotaIsShared(t *testing.T) {
	data, m := t.TempDir(), f005(t)
	var ids []string
	for _, c := range "abcdefghijkl" {
		id := "t" + string(c)
		ids = append(ids, id)
		m.answers[detailURL+id] = detail(id)
	}
	m.answers[listingURL] = listing(ids...)
	opts := options(data, "r1", m)
	clock := &fakeClock{now: epoch}
	opts.Collector.Clock = clock
	if _, err := Run(context.Background(), opts); err != nil {
		t.Fatal(err)
	}
	if m.total != 13 || clock.sleeps != 1 || clock.Now().Sub(epoch) != time.Minute {
		t.Errorf("%d requests, %d sleeps, %v passed", m.total, clock.sleeps, clock.Now().Sub(epoch))
	}
}

func TestLiveDisabled(t *testing.T) {
	for name, transport := range map[string]http.RoundTripper{"nil": nil, "default": http.DefaultTransport} {
		t.Run(name, func(t *testing.T) {
			data := t.TempDir()
			opts := options(data, "r1", nil)
			opts.Collector.Transport = transport
			opts.Steam = steamRecords()
			report, err := Run(context.Background(), opts)
			if !errors.Is(err, pubg.ErrTournamentLiveDisabled) || report.Complete {
				t.Fatalf("err %v", err)
			}
			var stored Matrix
			if err := json.Unmarshal([]byte(read(t, MatrixPath(data, "r1"))), &stored); err != nil {
				t.Fatal(err)
			}
			if len(stored.Steps) != len(allSteps) {
				t.Errorf("%d steps", len(stored.Steps))
			}
			for _, row := range stored.Steps {
				if row.Evidence != EvidenceNotRun || row.Conclusion != Unknown || row.Requests != 0 || row.Reasons[ReasonLiveDisabled] != 1 {
					t.Errorf("row %+v", row)
				}
			}
			if _, err := os.Stat(filepath.Join(data, "bronze")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("Bronze was touched: %v", err)
			}
		})
	}
}

func TestUnknownDetailRoute(t *testing.T) {
	data, m := t.TempDir(), f005(t)
	opts := options(data, "r1", m)
	opts.Routes.Detail = nil
	report, err := Run(context.Background(), opts)
	if err != nil || m.total != 1 || report.Matrix.Row(StepDetail).Reasons[ReasonRouteUnverified] != 1 {
		t.Errorf("err %v, %d requests, row %+v", err, m.total, report.Matrix.Row(StepDetail))
	}
}

func TestRefusedBeforeRequest(t *testing.T) {
	for name, change := range map[string]func(*Options){
		"no key":            func(o *Options) { o.APIKey = "" },
		"no listing route":  func(o *Options) { o.Routes.Listing = "" },
		"HTTP route":        func(o *Options) { o.Routes.Listing = "http://mock.invalid/listing" },
		"no shard":          func(o *Options) { o.Shard = "" },
		"steam shard":       func(o *Options) { o.Shard = "steam" },
		"unsafe run ID":     func(o *Options) { o.RunID = "../r1" },
		"no data root":      func(o *Options) { o.DataDir = "" },
		"fallback not true": func(o *Options) { o.Steam = []discovery.Record{{Shard: "tournament", MatchID: "m1"}} },
	} {
		t.Run(name, func(t *testing.T) {
			data, m := t.TempDir(), f005(t)
			opts := options(data, "r1", m)
			change(&opts)
			if _, err := Run(context.Background(), opts); err == nil || strings.Contains(err.Error(), testKey) {
				t.Errorf("err %v", err)
			}
			if entries, err := os.ReadDir(data); err != nil || len(entries) != 0 || m.total != 0 {
				t.Errorf("files %v (%v), %d requests", entries, err, m.total)
			}
		})
	}

	data, m := t.TempDir(), f005(t)
	if err := os.MkdirAll(filepath.Join(data, "runs", "r1"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := Run(context.Background(), options(data, "r1", m)); !errors.Is(err, discovery.ErrRunExists) || m.total != 0 {
		t.Errorf("existing run: %v, %d requests", err, m.total)
	}
}

func TestCanceled(t *testing.T) {
	data, m := t.TempDir(), f005(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	report, err := Run(ctx, options(data, "r1", m))
	if !errors.Is(err, context.Canceled) || m.total != 0 || report.Complete {
		t.Errorf("err %v, %d requests", err, m.total)
	}
	if raw := read(t, MatrixPath(data, "r1")); !bytes.Contains([]byte(raw), []byte(pubg.ReasonCanceled)) {
		t.Errorf("matrix: %s", raw)
	}
}
