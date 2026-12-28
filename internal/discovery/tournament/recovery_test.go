package tournament

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

// CR-005-05: each discovery method of a Steam match keeps its own line.
func TestSteamKeepsEveryDiscoveryMethod(t *testing.T) {
	data, m := t.TempDir(), f005(t)
	opts := options(data, "r1", m)
	for _, source := range []string{discovery.SourceSamplesAPI, discovery.SourceIDsFile, discovery.SourceSamplesFile, discovery.SourceIDsFile} {
		opts.Steam = append(opts.Steam, discovery.BuildRecords("steam", source, []string{"s1"}, epoch)...)
	}
	report, err := Run(context.Background(), opts)
	if err != nil || report.Steam.Summary.UniqueIDs != 1 || report.Steam.Summary.Complete != 1 {
		t.Fatalf("err %v, Steam %+v", err, report.Steam.Summary)
	}
	if m.count[steamURL+"s1"] != 1 || m.count[assetURL+"s1"] != 1 {
		t.Errorf("requests: %v", m.count)
	}
	manifest := storage.DigestOf([]byte(read(t, data, "bronze", "manifests", "steam", "s1.json"))).SHA256
	methods := map[string]int{}
	for _, s := range readSources(t, data, "r1") {
		if s.SourceType != "steam" {
			continue
		}
		methods[s.DiscoveryMethod]++
		if s.MatchID != "s1" || s.RunID != "r1"+SteamSuffix || s.ManifestSHA256 != manifest || s.TournamentID != nil {
			t.Errorf("source: %+v", s)
		}
	}
	if len(methods) != 2 || methods["samples"] != 1 || methods["explicit"] != 1 {
		t.Errorf("methods: %v", methods)
	}
}

// CR-005-08: a match found in two ways is one snapshot line and one pair.
func TestSteamSnapshotHasOneLinePerMatch(t *testing.T) {
	data, m := t.TempDir(), f005(t)
	opts := options(data, "r1", m)
	opts.Steam = append(discovery.BuildRecords("steam", discovery.SourceSamplesAPI, []string{"s1"}, epoch.Add(-time.Hour)),
		discovery.BuildRecords("steam", discovery.SourceIDsFile, []string{"s1"}, epoch)...)
	if _, err := Run(context.Background(), opts); err != nil {
		t.Fatal(err)
	}
	again := options(data, "r2", m)
	again.Steam = opts.Steam
	if _, err := Rerun(context.Background(), again, "r1"); err != nil {
		t.Fatal(err)
	}
	// Four requests are for the tournament part. The rerun sends none.
	if m.count[steamURL+"s1"] != 1 || m.count[assetURL+"s1"] != 1 || m.total != 6 {
		t.Errorf("requests: %v", m.count)
	}
	for _, kind := range []string{storage.Matches, storage.Telemetry, storage.Manifests} {
		if files, err := os.ReadDir(filepath.Join(data, "bronze", kind, "steam")); err != nil || len(files) != 1 {
			t.Errorf("%s: %v, %v", kind, files, err)
		}
	}
	for _, runID := range []string{"r1", "r2"} {
		records, err := discovery.ParseSnapshot([]byte(read(t, data, "runs", runID+SteamSuffix, "ids.jsonl")))
		if err != nil || !reflect.DeepEqual(records, opts.Steam[:1]) {
			t.Errorf("%s: snapshot %v, %v", runID, records, err)
		}
		found := map[string]time.Time{}
		lines := 0
		for _, s := range readSources(t, data, runID) {
			if s.SourceType == "steam" {
				found[s.DiscoveryMethod] = s.DiscoveredAt
				lines++
			}
		}
		if want := map[string]time.Time{"samples": epoch.Add(-time.Hour), "explicit": epoch}; lines != 2 || !reflect.DeepEqual(found, want) {
			t.Errorf("%s: %d lines, %v", runID, lines, found)
		}
	}
}

// CR-005-09: an unknown source is refused before anything is written or sent,
// also when live access is disabled.
func TestSteamSourceMustBeKnown(t *testing.T) {
	for _, source := range []string{"", "unknown", "Samples_API", "explicit", discovery.SourceTournamentMock} {
		for name, run := range map[string]func(Options) error{
			"run":   func(o Options) error { _, err := Run(context.Background(), o); return err },
			"rerun": func(o Options) error { _, err := Rerun(context.Background(), o, "r0"); return err },
			"live": func(o Options) error {
				o.Collector.Transport = nil
				_, err := Run(context.Background(), o)
				return err
			},
		} {
			t.Run(name+" "+source, func(t *testing.T) {
				data, m := t.TempDir(), f005(t)
				opts := options(data, "r1", m)
				opts.Steam = append(steamRecords(), discovery.BuildRecords("steam", source, []string{"s2"}, epoch)...)
				if err := run(opts); err == nil || !strings.Contains(err.Error(), "unknown source") {
					t.Errorf("err %v", err)
				}
				if entries, err := os.ReadDir(data); err != nil || len(entries) != 0 || m.total != 0 {
					t.Errorf("files %v (%v), %d requests", entries, err, m.total)
				}
			})
		}
	}
}

// CR-005-10: bytes of a match that needed a retry or a redirect are not taken
// for telemetry.
func TestKeptTelemetryAfterRetryOrRedirect(t *testing.T) {
	for name, first := range map[string]func(*http.Request) *http.Response{
		"retry": func(req *http.Request) *http.Response {
			return &http.Response{StatusCode: 200, Header: http.Header{}, ContentLength: 1000, Body: io.NopCloser(strings.NewReader(`{"data":`)), Request: req}
		},
		"redirect": func(*http.Request) *http.Response { // without Request, as a mock may return it
			return &http.Response{StatusCode: 302, Header: http.Header{"Location": {assetURL + "moved"}}, Body: http.NoBody}
		},
	} {
		t.Run(name, func(t *testing.T) {
			data, m := t.TempDir(), f005(t)
			m.answers[assetURL+"moved"] = match("m1")
			if _, err := Run(context.Background(), options(data, "r1", m)); err != nil {
				t.Fatal(err)
			}
			writeText(t, storage.New(data).Path(storage.Matches, "tournament", "m1"), "damaged")

			opts := options(data, "r2", m)
			calls := 0
			opts.Collector.Transport = transportFunc(func(req *http.Request) (*http.Response, error) {
				if calls++; calls == 1 {
					return first(req), nil
				}
				return m.RoundTrip(req)
			})
			report, err := Rerun(context.Background(), opts, "r1")
			if err != nil || !report.Complete || calls != 2 || m.count[assetURL+"m1"] != 1 {
				t.Fatalf("complete %v, err %v, %d calls, requests %v", report.Complete, err, calls, m.count)
			}
			if row := report.Matrix.Row(StepMatch); row.Requests != 2 || row.Succeeded != 1 || row.Reused != 0 {
				t.Errorf("match: %+v", row)
			}
			if row := report.Matrix.Row(StepTelemetry); row.Requests != 0 || row.Attempted != 0 || row.Reused != 1 {
				t.Errorf("telemetry: %+v", row)
			}
		})
	}
}

// CR-005-06: a repeated snapshot line is one match, and lines that contradict
// each other are refused before anything is written.
func TestRerunOfRepeatedSnapshotLine(t *testing.T) {
	for name, tt := range map[string]struct {
		repeat  func(line string) string
		refused bool
	}{
		"identical": {func(line string) string { return line }, false},
		"conflicting": {func(line string) string {
			return strings.Replace(line, "2026-12-28", "2026-12-27", 1)
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			data, m := t.TempDir(), f005(t)
			if _, err := Run(context.Background(), options(data, "r1", m)); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(data, "runs", "r1", "ids.jsonl")
			line := read(t, path)
			writeText(t, path, line+tt.repeat(line))

			sent := m.total
			report, err := Rerun(context.Background(), options(data, "r2", m), "r1")
			if m.total != sent {
				t.Errorf("%d requests", m.total-sent)
			}
			if tt.refused {
				if err == nil {
					t.Error("snapshot was accepted")
				}
				if _, err := os.Stat(filepath.Join(data, "runs", "r2")); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("run was written: %v", err)
				}
				return
			}
			if err != nil || !report.Complete || len(report.Records) != 1 {
				t.Fatalf("complete %v, err %v, records %v", report.Complete, err, report.Records)
			}
			for _, step := range []string{StepMatchIDs, StepMatch, StepAsset, StepTelemetry} {
				if row := report.Matrix.Row(step); row.Reused != 1 || row.Attempted != 0 {
					t.Errorf("row %+v", row)
				}
			}
			if sources := readSources(t, data, "r2"); len(sources) != 1 {
				t.Errorf("sources: %+v", sources)
			}
		})
	}
}

// CR-005-07: a repaired pair counts as reused in the steps that needed no GET.
func TestRecoveryCountsEachStep(t *testing.T) {
	type counts struct{ requests, attempted, succeeded, reused int }
	bronze := func(data, kind, id string) string { return storage.New(data).Path(kind, "tournament", id) }
	damage := func(t *testing.T, data, kind, id string) { writeText(t, bronze(data, kind, id), "damaged") }
	kept := counts{reused: 3}
	fetched := counts{1, 1, 1, 2}
	selected := counts{0, 1, 1, 2} // the asset step itself sends nothing

	for name, tt := range map[string]struct {
		change                  func(t *testing.T, data string, m *mock)
		match, asset, telemetry counts
		schema                  int
		failed                  bool // the storage failure ends the run
		complete                bool
	}{
		"match": {
			change: func(t *testing.T, data string, _ *mock) { damage(t, data, storage.Matches, "m1") },
			match:  fetched, asset: selected, telemetry: kept, schema: 1, complete: true,
		},
		"telemetry": {
			change: func(t *testing.T, data string, _ *mock) { damage(t, data, storage.Telemetry, "m1") },
			match:  kept, asset: kept, telemetry: fetched, schema: 1, complete: true,
		},
		"match and telemetry of different pairs": {
			change: func(t *testing.T, data string, _ *mock) {
				damage(t, data, storage.Matches, "m1")
				damage(t, data, storage.Telemetry, "m2")
			},
			match: fetched, asset: selected, telemetry: fetched, schema: 2, complete: true,
		},
		"match that changed since": {
			change: func(t *testing.T, data string, m *mock) {
				damage(t, data, storage.Matches, "m1")
				m.answers[matchesURL+"m1"] = answer{body: strings.Replace(match("m1").body, "Example", "Other", 1)}
			},
			match: fetched, asset: selected, telemetry: fetched, schema: 2, complete: true,
		},
		"manifest": {
			change: func(t *testing.T, data string, _ *mock) { removeFile(t, bronze(data, storage.Manifests, "m1")) },
			match:  kept, asset: kept, telemetry: fetched, schema: 1, complete: true,
		},
		"telemetry that is gone": {
			change: func(t *testing.T, data string, m *mock) {
				damage(t, data, storage.Telemetry, "m1")
				m.answers[assetURL+"m1"] = answer{status: 404}
			},
			match: kept, asset: kept, telemetry: counts{1, 1, 0, 2},
		},
		"match that cannot be written": {
			change: func(t *testing.T, data string, _ *mock) {
				path := bronze(data, storage.Matches, "m2") // the last one, so that no match stays pending
				removeFile(t, path)
				if err := os.Mkdir(path, 0o755); err != nil {
					t.Fatal(err)
				}
			},
			match: counts{1, 1, 0, 2}, asset: selected, telemetry: kept, failed: true,
		},
		// CR-005-10: the telemetry was downloaded, although nothing was written.
		"match that changed and cannot be written": {
			change: func(t *testing.T, data string, m *mock) {
				path := bronze(data, storage.Matches, "m2")
				removeFile(t, path)
				if err := os.Mkdir(path, 0o755); err != nil {
					t.Fatal(err)
				}
				m.answers[matchesURL+"m2"] = answer{body: strings.Replace(match("m2").body, "Example", "Other", 1)}
			},
			match: fetched, asset: selected, telemetry: counts{1, 1, 0, 2}, schema: 1, failed: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			data, m := t.TempDir(), twoTournaments(t)
			if report, err := Run(context.Background(), options(data, "r1", m)); err != nil || !report.Complete {
				t.Fatalf("first run: complete %v, err %v", report.Complete, err)
			}
			tt.change(t, data, m)

			m.count, m.total = map[string]int{}, 0
			report, err := Rerun(context.Background(), options(data, "r2", m), "r1")
			if (err != nil) != tt.failed || report.Complete != tt.complete {
				t.Errorf("complete %v, err %v", report.Complete, err)
			}
			for step, want := range map[string]counts{StepMatch: tt.match, StepAsset: tt.asset, StepTelemetry: tt.telemetry} {
				row := report.Matrix.Row(step)
				if got := (counts{row.Requests, row.Attempted, row.Succeeded, row.Reused}); got != want {
					t.Errorf("%s: %+v, want %+v", step, got, want)
				}
			}
			if row := report.Matrix.Row(StepSchema); row.Attempted != tt.schema || row.Succeeded != tt.schema {
				t.Errorf("schema: %+v, want %d", row, tt.schema)
			}
			// The mock counts on its own.
			sent := map[string]int{}
			for url, n := range m.count {
				for _, prefix := range []string{matchesURL, assetURL} {
					if strings.HasPrefix(url, prefix) {
						sent[prefix] += n
					}
				}
			}
			if sent[matchesURL] != tt.match.requests || sent[assetURL] != tt.telemetry.requests || m.total != sent[matchesURL]+sent[assetURL] {
				t.Errorf("requests: %v", m.count)
			}
		})
	}
}
