package tournament

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/collector"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

// CR-005-11: an asset under the match route is still telemetry.
func TestAssetUnderMatchRouteIsTelemetry(t *testing.T) {
	data, m := t.TempDir(), f005(t)
	m.answers[matchesURL+"m1"] = answer{body: strings.Replace(match("m1").body, assetURL+"m1", matchesURL+"asset1", 1)}
	m.answers[matchesURL+"asset1"] = telemetry()

	check := func(report Report, err error, requests, reused int) {
		t.Helper()
		if err != nil || !report.Complete {
			t.Fatalf("complete %v, err %v", report.Complete, err)
		}
		if row := report.Matrix.Row(StepMatch); row.Requests != requests || row.Succeeded != requests || row.Reused != reused {
			t.Errorf("match: %+v", row)
		}
		if row := report.Matrix.Row(StepTelemetry); row.Requests != 1 || row.Succeeded != 1 || row.Reused != 0 {
			t.Errorf("telemetry: %+v", row)
		}
	}
	report, err := Run(context.Background(), options(data, "r1", m))
	check(report, err, 1, 0)

	writeText(t, storage.New(data).Path(storage.Telemetry, "tournament", "m1"), "damaged")
	report, err = Rerun(context.Background(), options(data, "r2", m), "r1")
	check(report, err, 0, 1)
}

// CR-005-12: a match with two owners is collected once but belongs to neither,
// so neither the run nor its rerun is complete.
func TestConflictIsIncomplete(t *testing.T) {
	data, m := t.TempDir(), twoTournaments(t)
	m.answers[detailURL+"t2"] = detail("t2", "m2", "m3")
	first, err := Run(context.Background(), options(data, "r1", m))
	if err != nil {
		t.Fatal(err)
	}
	sent := m.total
	again, err := Rerun(context.Background(), options(data, "r2", m), "r1")
	if err != nil || m.total != sent || m.count[matchesURL+"m3"] != 1 {
		t.Fatalf("err %v, requests %v", err, m.count)
	}
	for runID, report := range map[string]Report{"r1": first, "r2": again} {
		if report.Complete || !reflect.DeepEqual(report.Conflicts, []string{"m3"}) || report.Matrix.Row(StepRelationships).Reasons[ReasonConflict] != 1 {
			t.Errorf("%s: complete %v, conflicts %v", runID, report.Complete, report.Conflicts)
		}
		if got, want := links(t, data, runID), map[string]string{"m1": "t1", "m2": "t2", "m3": ""}; !reflect.DeepEqual(got, want) {
			t.Errorf("%s: links %v, want %v", runID, got, want)
		}
	}
}

const (
	liveListingURL = "https://api.pubg.com/tournaments"
	liveDetailURL  = liveListingURL + "/t2"
	liveAssetURL   = "https://telemetry-cdn.pubg.com/"
)

// liveMock records every URL without its query. A live run sends one request at
// a time.
type liveMock struct {
	t       *testing.T
	answers map[string]answer
	urls    []string
}

func (m *liveMock) RoundTrip(req *http.Request) (*http.Response, error) {
	url, _, _ := strings.Cut(req.URL.String(), "?")
	m.urls = append(m.urls, url)
	want := ""
	if url == liveListingURL || url == liveDetailURL {
		want = "Bearer " + testKey
	}
	if req.Header.Get("Authorization") != want {
		m.t.Errorf("wrong Authorization for %s", url)
	}
	a, ok := m.answers[url]
	switch {
	case !ok:
		a.status = http.StatusNotFound
	case a.status == 0:
		a.status = http.StatusOK
	}
	if a.header == nil {
		a.header = http.Header{}
	}
	return &http.Response{StatusCode: a.status, Header: a.header, ContentLength: -1, Body: io.NopCloser(strings.NewReader(a.body)), Request: req}, nil
}

func liveMatch(id, host string) answer {
	return answer{body: strings.Replace(match(id).body, assetURL, host, 1)}
}

// newLiveMock has three tournaments. t2 refers to m5 twice and to m6.
func newLiveMock(t *testing.T) *liveMock {
	return &liveMock{t: t, answers: map[string]answer{
		liveListingURL:      listing("t1", "t2", "t3"),
		liveDetailURL:       detail("t2", "m5", "m5", "m6"),
		matchesURL + "m5":   liveMatch("m5", liveAssetURL),
		liveAssetURL + "m5": telemetry(),
	}}
}

func liveOptions(data, runID string, m http.RoundTripper) LiveOptions {
	return LiveOptions{
		DataDir: data, RunID: runID, TournamentID: "t2", APIKey: testKey,
		Collector: collector.Options{Transport: m, Clock: &fakeClock{now: epoch}},
	}
}

// CR-005-02: the scope of one match does not depend on the evidence. A mock
// given to RunLive is mock evidence in every file. The labels of the real
// network are checked through runSample, still without any network.
func TestLiveSelectsOneMatch(t *testing.T) {
	t.Run("mock", func(t *testing.T) {
		checkSample(t, RunLive, EvidenceMock, discovery.SourceTournamentMock, LiveNotRun)
	})
	t.Run("live labels", func(t *testing.T) {
		run := func(ctx context.Context, opts LiveOptions) (Report, error) { return runSample(ctx, opts, EvidenceLive) }
		checkSample(t, run, EvidenceLive, discovery.SourceTournamentLive, LiveSampleComplete)
	})
}

func checkSample(t *testing.T, run func(context.Context, LiveOptions) (Report, error), evidence, source, verification string) {
	data, m := t.TempDir(), newLiveMock(t)
	report, err := run(context.Background(), liveOptions(data, "r1", m))
	if err != nil || !report.Complete {
		t.Fatalf("complete %v, err %v, matrix %+v", report.Complete, err, report.Matrix)
	}
	if want := []string{liveListingURL, liveDetailURL, matchesURL + "m5", liveAssetURL + "m5"}; !reflect.DeepEqual(m.urls, want) {
		t.Errorf("requests %v", m.urls)
	}
	records, err := discovery.ParseSnapshot([]byte(read(t, data, "runs", "r1", "ids.jsonl")))
	if err != nil || len(records) != 1 || records[0].MatchID != "m5" || records[0].Source != source || records[0].Shard != "tournament" {
		t.Errorf("snapshot %+v, %v", records, err)
	}
	if got := read(t, data, "bronze", "tournaments", "listings", "r1.json"); got != m.answers[liveListingURL].body {
		t.Errorf("listing changed: %s", got)
	}
	if got := read(t, data, "bronze", "tournaments", "listings", "r1.manifest.json"); !strings.Contains(got, `"evidence":"`+evidence+`"`) {
		t.Errorf("listing sidecar: %s", got)
	}
	details, err := storage.New(data).Details("r1")
	if err != nil || len(details) != 1 || string(details[0].Document) != m.answers[liveDetailURL].body ||
		details[0].Evidence != evidence || len(details[0].MatchKeys) != 2 {
		t.Errorf("details %+v, %v", details, err)
	}
	if got := links(t, data, "r1"); !reflect.DeepEqual(got, map[string]string{"m5": "t2"}) {
		t.Errorf("links %v", got)
	}

	matrix := report.Matrix
	if matrix.LiveVerification != verification || matrix.Scope != ScopeOneMatch {
		t.Errorf("live verification %q, scope %q", matrix.LiveVerification, matrix.Scope)
	}
	for _, row := range matrix.Steps {
		if row.Evidence != evidence {
			t.Errorf("row %+v, want evidence %s", row, evidence)
		}
	}
	for _, step := range []string{StepListing, StepDetail, StepMatch, StepTelemetry} {
		if row := matrix.Row(step); row.Requests != 1 || row.Attempted != 1 || row.Succeeded != 1 {
			t.Errorf("row %+v", row)
		}
	}
	if row := matrix.Row(StepRetention); row.Conclusion != Unknown {
		t.Errorf("retention %+v", row)
	}
	raw := read(t, MatrixPath(data, "r1"))
	for _, secret := range []string{testKey, "SIGNEDSECRET", "pubg.com", `"t2"`, "m5"} {
		if strings.Contains(raw, secret) {
			t.Errorf("matrix contains %q", secret)
		}
	}

	// A rerun keeps the scope and never uses the transport, also for a repair.
	unused := transportFunc(func(*http.Request) (*http.Response, error) {
		t.Error("rerun sent a request")
		return nil, errors.New("unexpected")
	})
	rerun := func(runID string) Report {
		t.Helper()
		opts := options(data, runID, nil)
		opts.Collector.Transport = unused
		report, err := Rerun(context.Background(), opts, "r1")
		if err != nil {
			t.Fatal(err)
		}
		matrix := report.Matrix
		if matrix.LiveVerification != LiveNotRun || matrix.Scope != ScopeOneMatch || matrix.Row(StepMatch).Evidence != evidence {
			t.Errorf("%s: live verification %q, scope %q, match %+v", runID, matrix.LiveVerification, matrix.Scope, matrix.Row(StepMatch))
		}
		return report
	}
	if again := rerun("r2"); !again.Complete || again.Tournament.Summary.Skipped != 1 || again.Matrix.Row(StepDetail).Reused != 1 {
		t.Errorf("rerun: %+v", again.Matrix)
	}
	if got := links(t, data, "r2"); !reflect.DeepEqual(got, map[string]string{"m5": "t2"}) {
		t.Errorf("rerun links %v", got)
	}
	writeText(t, storage.New(data).Path(storage.Telemetry, "tournament", "m5"), "damaged")
	damaged := rerun("r3")
	if row := damaged.Matrix.Row(StepTelemetry); damaged.Complete || row.Requests != 0 || row.Reasons[pubg.ReasonRequestRefused] != 1 {
		t.Errorf("damaged: complete %v, telemetry %+v", damaged.Complete, row)
	}
}

// The snapshot of a live run must name the first match of the stored detail.
func TestLiveRerunRejectsOtherMatch(t *testing.T) {
	data, m := t.TempDir(), newLiveMock(t)
	if _, err := RunLive(context.Background(), liveOptions(data, "r1", m)); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(data, "runs", "r1", "ids.jsonl")
	writeText(t, path, strings.Replace(read(t, path), "m5", "m6", 1))
	sent := len(m.urls)
	opts := options(data, "r2", nil)
	opts.Collector.Transport = m
	report, err := Rerun(context.Background(), opts, "r1")
	if err != nil || report.Complete || len(m.urls) != sent || report.Matrix.Row(StepRelationships).Reasons[ReasonEvidenceUnproven] == 0 {
		t.Errorf("complete %v, err %v, requests %v", report.Complete, err, m.urls[sent:])
	}
}

func TestLiveBounds(t *testing.T) {
	moved := answer{status: http.StatusFound, header: http.Header{"Location": {liveAssetURL + "moved"}}}
	unavailable := answer{status: http.StatusServiceUnavailable}
	for name, tt := range map[string]struct {
		url      string
		answer   answer
		requests int
		step     string
		reason   string
	}{
		"listing 401":        {liveListingURL, answer{status: 401}, 1, StepListing, pubg.ReasonUnauthorized},
		"listing 503":        {liveListingURL, unavailable, 1, StepListing, "http_503"},
		"listing redirect":   {liveListingURL, moved, 1, StepListing, pubg.ReasonRedirectRefused},
		"not listed":         {liveListingURL, listing("t1", "t3"), 1, StepDetail, ReasonNotListed},
		"detail redirect":    {liveDetailURL, moved, 2, StepDetail, pubg.ReasonRedirectRefused},
		"no matches":         {liveDetailURL, detail("t2"), 2, StepRelationships, ReasonEmpty},
		"no relationship":    {liveDetailURL, answer{body: `{"data":{"type":"tournament","id":"t2"}}`}, 2, StepRelationships, ReasonFieldMissing},
		"match redirect":     {matchesURL + "m5", moved, 3, StepMatch, pubg.ReasonRedirectRefused},
		"match 503":          {matchesURL + "m5", unavailable, 4, StepMatch, pubg.ReasonRequestRefused},
		"asset on API host":  {matchesURL + "m5", liveMatch("m5", "https://api.pubg.com/"), 3, StepTelemetry, pubg.ReasonRequestRefused},
		"asset on like host": {matchesURL + "m5", liveMatch("m5", "https://telemetry-cdn.pubg.com.invalid/"), 3, StepTelemetry, pubg.ReasonRequestRefused},
		"asset over HTTP":    {matchesURL + "m5", liveMatch("m5", "http://telemetry-cdn.pubg.com/"), 3, StepAsset, pubg.ReasonAssetURLInvalid},
		"telemetry redirect": {liveAssetURL + "m5", moved, 4, StepTelemetry, pubg.ReasonRedirectRefused},
		"telemetry 503":      {liveAssetURL + "m5", unavailable, 4, StepTelemetry, pubg.ReasonRequestRefused},
	} {
		t.Run(name, func(t *testing.T) {
			data, m := t.TempDir(), newLiveMock(t)
			m.answers[tt.url] = tt.answer
			report, err := RunLive(context.Background(), liveOptions(data, "r1", m))
			if err != nil || report.Complete || report.Matrix.LiveVerification != LiveNotRun {
				t.Errorf("complete %v, err %v, live %q", report.Complete, err, report.Matrix.LiveVerification)
			}
			if len(m.urls) != tt.requests {
				t.Errorf("requests %v, want %d", m.urls, tt.requests)
			}
			if row := report.Matrix.Row(tt.step); row.Reasons[tt.reason] != 1 {
				t.Errorf("row %+v, want %s", row, tt.reason)
			}
			if _, ok := storage.New(data).Manifest("tournament", "m5"); ok {
				t.Error("missing data got a manifest")
			}
		})
	}
}

func TestLiveIncompleteLabel(t *testing.T) {
	m := newLiveMock(t)
	m.answers[liveDetailURL] = detail("t2")
	report, err := runSample(context.Background(), liveOptions(t.TempDir(), "r1", m), EvidenceLive)
	if err != nil || report.Complete || report.Matrix.LiveVerification != LiveSampleIncomplete {
		t.Errorf("complete %v, err %v, live %q", report.Complete, err, report.Matrix.LiveVerification)
	}
}

func wantEvidence(t *testing.T, report Report, want map[string]string) {
	t.Helper()
	for step, evidence := range want {
		if row := report.Matrix.Row(step); row.Evidence != evidence {
			t.Errorf("%s: %+v, want evidence %s", report.Matrix.RunID, row, evidence)
		}
	}
}

// rerunOffline reruns r1 or another run and fails on any request.
func rerunOffline(t *testing.T, data, runID, from string) Report {
	t.Helper()
	opts := options(data, runID, nil)
	opts.Collector.Transport = transportFunc(func(*http.Request) (*http.Response, error) {
		t.Error("rerun sent a request")
		return nil, errors.New("unexpected")
	})
	report, err := Rerun(context.Background(), opts, from)
	if err != nil {
		t.Fatal(err)
	}
	if report.Matrix.LiveVerification != LiveNotRun {
		t.Errorf("live verification %q", report.Matrix.LiveVerification)
	}
	return report
}

// CR-005-03: files that a mock run left in the same data root are kept, but
// they are not live evidence, in the live run and in its rerun.
func TestLiveReuseIsUnverified(t *testing.T) {
	for name, tt := range map[string]struct {
		damaged  string
		requests int
		evidence map[string]string
	}{
		"whole pair": {"", 2, map[string]string{
			StepMatch: EvidenceUnverified, StepAsset: EvidenceUnverified, StepTelemetry: EvidenceUnverified, StepMetadata: EvidenceUnverified,
		}},
		"match only": {storage.Telemetry, 3, map[string]string{
			StepMatch: EvidenceUnverified, StepAsset: EvidenceUnverified, StepTelemetry: EvidenceLive, StepMetadata: EvidenceUnverified,
		}},
		"telemetry only": {storage.Matches, 3, map[string]string{
			StepMatch: EvidenceLive, StepAsset: EvidenceLive, StepTelemetry: EvidenceUnverified, StepMetadata: EvidenceLive,
		}},
	} {
		t.Run(name, func(t *testing.T) {
			data, m := t.TempDir(), newLiveMock(t)
			if report, err := RunLive(context.Background(), liveOptions(data, "r1", m)); err != nil || !report.Complete {
				t.Fatalf("mock run: complete %v, err %v", report.Complete, err)
			}
			store := storage.New(data)
			manifest := read(t, store.Path(storage.Manifests, "tournament", "m5"))
			if tt.damaged != "" {
				writeText(t, store.Path(tt.damaged, "tournament", "m5"), "damaged")
			}

			m.urls = nil
			report, err := runSample(context.Background(), liveOptions(data, "r2", m), EvidenceLive)
			if err != nil || !report.Complete || len(m.urls) != tt.requests {
				t.Fatalf("complete %v, err %v, requests %v", report.Complete, err, m.urls)
			}
			if report.Matrix.LiveVerification != LiveSampleIncomplete {
				t.Errorf("live verification %q", report.Matrix.LiveVerification)
			}
			wantEvidence(t, report, map[string]string{StepListing: EvidenceLive, StepDetail: EvidenceLive})
			wantEvidence(t, report, tt.evidence)
			if tt.damaged == "" && read(t, store.Path(storage.Manifests, "tournament", "m5")) != manifest {
				t.Error("the good pair was changed")
			}

			wantEvidence(t, rerunOffline(t, data, "r3", "r2"), tt.evidence)
		})
	}
}

// CR-005-03: a live run does not vouch for a pair that was replaced after it.
func TestLiveRerunOfReplacedPair(t *testing.T) {
	data, m := t.TempDir(), newLiveMock(t)
	if _, err := runSample(context.Background(), liveOptions(data, "r1", m), EvidenceLive); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{storage.Matches, storage.Telemetry, storage.Manifests} {
		removeFile(t, storage.New(data).Path(kind, "tournament", "m5"))
	}
	opts := liveOptions(data, "r2", m)
	opts.Collector.Clock = &fakeClock{now: epoch.Add(time.Hour)}
	if report, err := RunLive(context.Background(), opts); err != nil || !report.Complete {
		t.Fatalf("mock run: complete %v, err %v", report.Complete, err)
	}
	wantEvidence(t, rerunOffline(t, data, "r3", "r1"), map[string]string{
		StepDetail: EvidenceLive, StepMatch: EvidenceUnverified, StepAsset: EvidenceUnverified, StepTelemetry: EvidenceUnverified,
	})
}

// CR-005-04: a live run without matches is still live in a rerun, as far as its
// matrix and sidecars agree.
func TestLiveRerunOfEmptySnapshot(t *testing.T) {
	relabel := func(t *testing.T, path string) {
		t.Helper()
		raw := read(t, path)
		changed := strings.NewReplacer(`"evidence":"live"`, `"evidence":"mock"`, `"evidence": "live"`, `"evidence": "mock"`).Replace(raw)
		if changed == raw {
			t.Fatal("nothing to relabel")
		}
		writeText(t, path, changed)
	}
	for name, tt := range map[string]struct {
		change          func(t *testing.T, data string)
		listing, detail string
	}{
		"intact": {func(*testing.T, string) {}, EvidenceLive, EvidenceLive},
		"listing sidecar is mock": {func(t *testing.T, data string) {
			relabel(t, filepath.Join(data, "bronze", "tournaments", "listings", "r1.manifest.json"))
		}, EvidenceUnverified, EvidenceLive},
		"detail sidecar is mock": {func(t *testing.T, data string) {
			relabel(t, detailFile(data, "t2", "r1.manifest.json"))
		}, EvidenceLive, EvidenceUnverified},
		"matrix is mock": {func(t *testing.T, data string) {
			relabel(t, MatrixPath(data, "r1"))
		}, EvidenceUnverified, EvidenceUnverified},
		"no matrix": {func(t *testing.T, data string) {
			removeFile(t, MatrixPath(data, "r1"))
		}, EvidenceUnverified, EvidenceUnverified},
	} {
		t.Run(name, func(t *testing.T) {
			data, m := t.TempDir(), newLiveMock(t)
			m.answers[liveDetailURL] = detail("t2")
			if _, err := runSample(context.Background(), liveOptions(data, "r1", m), EvidenceLive); err != nil {
				t.Fatal(err)
			}
			if ids := read(t, data, "runs", "r1", "ids.jsonl"); ids != "" {
				t.Fatalf("snapshot %q", ids)
			}
			tt.change(t, data)

			report := rerunOffline(t, data, "r2", "r1")
			if report.Complete {
				t.Error("a run without matches is complete")
			}
			wantEvidence(t, report, map[string]string{StepListing: tt.listing, StepDetail: tt.detail, StepRelationships: tt.detail})
			for step, evidence := range map[string]string{StepListing: tt.listing, StepDetail: tt.detail} {
				if row := report.Matrix.Row(step); (row.Reused == 1) != (evidence == EvidenceLive) {
					t.Errorf("row %+v", row)
				}
			}
		})
	}
}

// CR-005-04: a single row of the matrix that is missing or contradicts the
// sidecars makes that step and the discovery steps after it unverified.
func TestLiveRerunOfDisputedRow(t *testing.T) {
	discoverySteps := []string{StepListing, StepDetail, StepRelationships, StepMatchIDs}
	for _, evidence := range []string{EvidenceLive, EvidenceMock} {
		other := EvidenceMock
		if evidence == EvidenceMock {
			other = EvidenceLive
		}
		for _, snapshot := range []string{"empty", "one match"} {
			for _, change := range []string{"relabeled", "missing"} {
				for i, disputed := range discoverySteps {
					t.Run(strings.Join([]string{evidence, snapshot, disputed, change}, " "), func(t *testing.T) {
						data, m := t.TempDir(), newLiveMock(t)
						if snapshot == "empty" {
							m.answers[liveDetailURL] = detail("t2")
						}
						if _, err := runSample(context.Background(), liveOptions(data, "r1", m), evidence); err != nil {
							t.Fatal(err)
						}
						var stored Matrix
						if err := json.Unmarshal([]byte(read(t, MatrixPath(data, "r1"))), &stored); err != nil {
							t.Fatal(err)
						}
						if change == "relabeled" {
							stored.Row(disputed).Evidence = other
						} else {
							stored.Row(disputed).Step = "removed"
						}
						raw, err := json.Marshal(stored)
						if err != nil {
							t.Fatal(err)
						}
						writeText(t, MatrixPath(data, "r1"), string(raw))

						report := rerunOffline(t, data, "r2", "r1")
						if report.Complete {
							t.Error("contradictory evidence is complete")
						}
						want := map[string]string{}
						for j, step := range discoverySteps {
							want[step] = evidence
							if j >= i {
								want[step] = EvidenceUnverified
							}
						}
						// Without a trusted listing row, no label is left for the pair.
						want[StepMatch], want[StepTelemetry] = evidence, evidence
						if disputed == StepListing {
							want[StepMatch], want[StepTelemetry] = EvidenceUnverified, EvidenceUnverified
						}
						wantEvidence(t, report, want)

						detailTrusted := disputed == StepRelationships || disputed == StepMatchIDs
						if row := report.Matrix.Row(StepDetail); (row.Reused == 1) != detailTrusted {
							t.Errorf("detail %+v", row)
						}
						if snapshot == "one match" {
							owner := ""
							if detailTrusted {
								owner = "t2"
							}
							if got := links(t, data, "r2"); !reflect.DeepEqual(got, map[string]string{"m5": owner}) {
								t.Errorf("links %v, want owner %q", got, owner)
							}
						}
					})
				}
			}
		}
	}
}

// CR-005-04: if the snapshot contradicts the matrix, nothing is live.
func TestLiveRerunOfRelabeledSnapshot(t *testing.T) {
	data, m := t.TempDir(), newLiveMock(t)
	if _, err := runSample(context.Background(), liveOptions(data, "r1", m), EvidenceLive); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(data, "runs", "r1", "ids.jsonl")
	writeText(t, path, strings.Replace(read(t, path), discovery.SourceTournamentLive, discovery.SourceTournamentMock, 1))
	report := rerunOffline(t, data, "r2", "r1")
	if report.Complete {
		t.Error("contradictory evidence is complete")
	}
	for _, row := range report.Matrix.Steps {
		if row.Evidence != EvidenceUnverified {
			t.Errorf("row %+v", row)
		}
	}
}

func TestLiveRefusedBeforeRequest(t *testing.T) {
	for name, change := range map[string]func(*LiveOptions){
		"injected network":     func(o *LiveOptions) { o.Collector.Transport = &http.Transport{} },
		"no key":               func(o *LiveOptions) { o.APIKey = "" },
		"no tournament":        func(o *LiveOptions) { o.TournamentID = "" },
		"unsafe tournament ID": func(o *LiveOptions) { o.TournamentID = "../t2" },
		"unsafe run ID":        func(o *LiveOptions) { o.RunID = "../r1" },
	} {
		t.Run(name, func(t *testing.T) {
			data, m := t.TempDir(), newLiveMock(t)
			opts := liveOptions(data, "r1", m)
			change(&opts)
			if _, err := RunLive(context.Background(), opts); err == nil {
				t.Error("accepted")
			}
			if entries, err := os.ReadDir(data); err != nil || len(entries) != 0 || len(m.urls) != 0 {
				t.Errorf("files %v (%v), requests %v", entries, err, m.urls)
			}
		})
	}
}
