package tournament

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

// twoTournaments links m1 and m3 to t1 and m2 to t2.
func twoTournaments(t *testing.T) *mock {
	m := f005(t)
	m.answers[listingURL] = listing("t1", "t2")
	m.answers[detailURL+"t1"] = detail("t1", "m1", "m3")
	m.answers[detailURL+"t2"] = detail("t2", "m2")
	for _, id := range []string{"m2", "m3"} {
		m.answers[matchesURL+id] = match(id)
		m.answers[assetURL+id] = telemetry()
	}
	return m
}

func detailFile(data, tournamentID, name string) string {
	return filepath.Join(data, "bronze", "tournaments", "details", tournamentID, name)
}

func removeFile(t *testing.T, path string) {
	t.Helper()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
}

func writeText(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// setKeys changes only match_keys, which the checksum does not cover.
func setKeys(t *testing.T, data, tournamentID string, keys ...storage.MatchKey) {
	t.Helper()
	path := detailFile(data, tournamentID, "r1.manifest.json")
	var m storage.DetailManifest
	if err := json.Unmarshal([]byte(read(t, path)), &m); err != nil {
		t.Fatal(err)
	}
	m.MatchKeys = keys
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	writeText(t, path, string(raw))
}

// links maps each match in sources.jsonl to its tournament, or to "".
func links(t *testing.T, data, runID string) map[string]string {
	t.Helper()
	got := map[string]string{}
	for _, s := range readSources(t, data, runID) {
		got[s.MatchID] = ""
		if s.TournamentID != nil {
			got[s.MatchID] = *s.TournamentID
		}
		if (s.TournamentID == nil) != (s.TournamentPath == nil) {
			t.Errorf("half a link: %+v", s)
		}
	}
	return got
}

// CR-005-03 and CR-005-04: a rerun exports only links that the stored
// documents prove, and is complete only if all of discovery is still proven.
func TestRerunChecksEvidence(t *testing.T) {
	key := func(id string) storage.MatchKey { return storage.MatchKey{Shard: "tournament", MatchID: id} }
	stolen := func(t *testing.T, data string) { setKeys(t, data, "t1", key("m1"), key("m2"), key("m3")) }
	matrixOf := func(data string) string { return MatrixPath(data, "r1") }
	intact := map[string]string{"m1": "t1", "m2": "t2", "m3": "t1"}
	noT1 := map[string]string{"m1": "", "m2": "t2", "m3": ""}
	none := map[string]string{"m1": "", "m2": "", "m3": ""}

	for name, tt := range map[string]struct {
		damage   func(t *testing.T, data string)
		links    map[string]string
		complete bool
	}{
		"intact": {func(*testing.T, string) {}, intact, true},
		"no matrix": {func(t *testing.T, data string) {
			removeFile(t, matrixOf(data))
		}, intact, true},
		"extra match_keys": {stolen, noT1, false},
		"missing match_keys": {func(t *testing.T, data string) {
			setKeys(t, data, "t1", key("m1"))
		}, noT1, false},
		"repeated match_keys": {func(t *testing.T, data string) {
			setKeys(t, data, "t1", key("m1"), key("m1"))
		}, noT1, false},
		"match_keys of another shard": {func(t *testing.T, data string) {
			setKeys(t, data, "t1", storage.MatchKey{Shard: "steam", MatchID: "m1"}, key("m3"))
		}, noT1, false},
		"no sidecar": {func(t *testing.T, data string) {
			removeFile(t, detailFile(data, "t2", "r1.manifest.json"))
		}, none, false},
		"extra match_keys and no sidecar": {func(t *testing.T, data string) {
			stolen(t, data)
			removeFile(t, detailFile(data, "t2", "r1.manifest.json"))
		}, none, false},
		"no detail and no matrix": {func(t *testing.T, data string) {
			removeFile(t, detailFile(data, "t2", "r1.manifest.json"))
			removeFile(t, detailFile(data, "t2", "r1.json"))
			removeFile(t, matrixOf(data))
		}, none, false},
		"no listing sidecar": {func(t *testing.T, data string) {
			removeFile(t, filepath.Join(data, "bronze", "tournaments", "listings", "r1.manifest.json"))
		}, intact, false},
		"shorter snapshot": {func(t *testing.T, data string) {
			path := filepath.Join(data, "runs", "r1", "ids.jsonl")
			_, rest, _ := strings.Cut(read(t, path), "\n") // m1 comes first
			writeText(t, path, rest)
		}, map[string]string{"m2": "t2", "m3": "t1"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			data, m := t.TempDir(), twoTournaments(t)
			first, err := Run(context.Background(), options(data, "r1", m))
			if err != nil || !first.Complete || !reflect.DeepEqual(links(t, data, "r1"), intact) {
				t.Fatalf("first run: complete %v, err %v, links %v", first.Complete, err, links(t, data, "r1"))
			}
			tt.damage(t, data)

			sent := m.total
			report, err := Rerun(context.Background(), options(data, "r2", m), "r1")
			if err != nil || m.total != sent {
				t.Fatalf("err %v, %d requests", err, m.total-sent)
			}
			if got := links(t, data, "r2"); !reflect.DeepEqual(got, tt.links) {
				t.Errorf("links %v, want %v", got, tt.links)
			}
			if report.Complete != tt.complete {
				t.Errorf("complete %v, matrix %+v", report.Complete, report.Matrix)
			}
			if tt.complete {
				for step, want := range map[string]int{StepListing: 1, StepDetail: 2, StepRelationships: 2, StepMatch: 3} {
					if row := report.Matrix.Row(step); row.Reused != want || row.Requests != 0 || row.Attempted != 0 || row.Conclusion != Observed {
						t.Errorf("row %+v, want %d reused", row, want)
					}
				}
			}
		})
	}
}

func TestRerunRejectsChangedDetail(t *testing.T) {
	data, m := t.TempDir(), twoTournaments(t)
	if _, err := Run(context.Background(), options(data, "r1", m)); err != nil {
		t.Fatal(err)
	}
	writeText(t, detailFile(data, "t2", "r1.json"), detail("t2").body)
	sent := m.total
	report, err := Rerun(context.Background(), options(data, "r2", m), "r1")
	if err == nil || report.Complete || m.total != sent {
		t.Errorf("complete %v, err %v, %d requests", report.Complete, err, m.total-sent)
	}
	if _, err := os.Stat(storage.SourcesPath(data, "r2")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("sources were written: %v", err)
	}
}

// A detail that failed in the first run is still missing in a rerun, but it
// does not take away the links that were proven then.
func TestRerunOfPartialRun(t *testing.T) {
	data, m := t.TempDir(), twoTournaments(t)
	m.answers[detailURL+"t2"] = answer{status: 401}
	if report, err := Run(context.Background(), options(data, "r1", m)); err != nil || report.Complete {
		t.Fatalf("first run: complete %v, err %v", report.Complete, err)
	}
	report, err := Rerun(context.Background(), options(data, "r2", m), "r1")
	if err != nil || report.Complete {
		t.Errorf("complete %v, err %v", report.Complete, err)
	}
	if row := report.Matrix.Row(StepDetail); row.Reused != 1 || row.Reasons[ReasonEvidenceUnproven] != 1 {
		t.Errorf("detail: %+v", row)
	}
	if got, want := links(t, data, "r2"), map[string]string{"m1": "t1", "m3": "t1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("links %v, want %v", got, want)
	}
}

// CR-005-02: neither the document nor its sidecar is stored if any decoded
// string or member name holds the key.
func TestEscapedKeyIsNotStored(t *testing.T) {
	escaped := `\u0073` + testKey[1:]
	for name, extra := range map[string]string{
		"value":       `"note":"` + escaped + `",`,
		"member name": `"` + escaped + `":1,`,
		"nested":      `"meta":{"a":["x ` + escaped + `"]},`,
	} {
		for step, url := range map[string]string{StepListing: listingURL, StepDetail: detailURL + "t1"} {
			t.Run(step+" "+name, func(t *testing.T) {
				data, m := t.TempDir(), f005(t)
				m.answers[url] = answer{body: "{" + extra + m.answers[url].body[1:]}
				report, err := Run(context.Background(), options(data, "r1", m))
				if err != nil || report.Complete {
					t.Fatalf("complete %v, err %v", report.Complete, err)
				}
				if row := report.Matrix.Row(step); row.Reasons[pubg.ReasonInvalidSchema] != 1 {
					t.Errorf("row %+v", row)
				}
				dir := filepath.Join(data, "bronze", "tournaments", "listings")
				if step == StepDetail {
					dir = filepath.Join(data, "bronze", "tournaments", "details", "t1")
				}
				for _, file := range []string{"r1.json", "r1.manifest.json"} {
					if _, err := os.Stat(filepath.Join(dir, file)); !errors.Is(err, fs.ErrNotExist) {
						t.Errorf("%s was stored: %v", file, err)
					}
				}
			})
		}
	}
}
