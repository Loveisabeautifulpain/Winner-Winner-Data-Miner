package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
)

const (
	liveListing = "https://api.pubg.com/tournaments"
	liveDetail  = liveListing + "/tour-x"
	liveMatch   = "https://api.pubg.com/shards/tournament/matches/match-y"
	liveAsset   = "https://telemetry-cdn.pubg.com/match-y?sig=SECRET"
)

func liveBodies() map[string]string {
	return map[string]string{
		liveListing: `{"data":[{"type":"tournament","id":"other"},{"type":"tournament","id":"tour-x"}]}`,
		liveDetail:  `{"data":{"type":"tournament","id":"tour-x","relationships":{"matches":{"data":[{"type":"match","id":"match-y"},{"type":"match","id":"match-z"}]}}}}`,
		liveMatch:   `{"data":{"type":"match","id":"match-y","relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"a1","attributes":{"URL":"` + liveAsset + `"}}]}`,
		liveAsset:   telemetryFixture,
	}
}

func wantQuiet(t *testing.T, output string) {
	t.Helper()
	for _, secret := range []string{fakeKey, "SECRET", "tour-x", "match-y", "https://"} {
		if strings.Contains(output, secret) {
			t.Errorf("%q in output %q", secret, output)
		}
	}
}

func TestTournamentsLive(t *testing.T) {
	data := t.TempDir()
	m := &mockTransport{bodies: liveBodies()}
	code, stdout, stderr := runMock(m, fakeKey, "tournaments", "--live", "--tournament-id", "tour-x", "--data-dir", data, "--run-id", "demo")
	if code != exitOK {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	wantQuiet(t, stdout+stderr)
	want := []string{liveListing, liveDetail, liveMatch, liveAsset}
	if len(m.requests) != len(want) {
		t.Fatalf("%d requests", len(m.requests))
	}
	for i, req := range m.requests {
		if keyed := req.Header.Get("Authorization") == "Bearer "+fakeKey; req.URL.String() != want[i] || keyed != (i < 2) {
			t.Errorf("request %d: keyed %v", i, keyed)
		}
	}

	// CR-005-02: an injected transport is mock evidence, also through the CLI.
	matrix, err := os.ReadFile(filepath.Join(data, "runs", "demo", "capability.json"))
	if err != nil || !strings.Contains(string(matrix), `"live_verification": "NOT_RUN"`) || strings.Contains(string(matrix), `"evidence": "live"`) {
		t.Errorf("matrix (%v):\n%s", err, matrix)
	}

	// The good pair needs no request. A damaged one is refused, not downloaded.
	collect := func(runID string) (int, string) {
		m := &mockTransport{bodies: liveBodies()}
		code, stdout, stderr := runMock(m, "", "collect", "--snapshot", filepath.Join(data, "runs", "demo", "ids.jsonl"), "--data-dir", data, "--run-id", runID)
		if len(m.requests) != 0 {
			t.Errorf("%s: %d requests", runID, len(m.requests))
		}
		return code, stdout + stderr
	}
	if code, output := collect("again"); code != exitOK || !strings.Contains(output, "1 skipped") {
		t.Errorf("collect: exit %d, %q", code, output)
	}
	if err := os.Remove(filepath.Join(data, "bronze", "telemetry", "tournament", "match-y.json")); err != nil {
		t.Fatal(err)
	}
	if code, output := collect("damaged"); code != exitError || !strings.Contains(output, discovery.SourceTournamentMock) {
		t.Errorf("damaged: exit %d, %q", code, output)
	}
}

// A snapshot from the real network is refused just the same.
func TestCollectLiveSnapshotSendsNothing(t *testing.T) {
	data := t.TempDir()
	records := discovery.BuildRecords("tournament", discovery.SourceTournamentLive, []string{"match-y"}, fixedNow())
	snapshot, err := discovery.WriteSnapshot(data, "demo", records)
	if err != nil {
		t.Fatal(err)
	}
	m := &mockTransport{bodies: liveBodies()}
	code, _, stderr := runMock(m, "", "collect", "--snapshot", snapshot, "--data-dir", data, "--run-id", "again")
	if code != exitError || !strings.Contains(stderr, discovery.SourceTournamentLive) || len(m.requests) != 0 {
		t.Errorf("exit %d, %d requests, stderr %q", code, len(m.requests), stderr)
	}
}

func TestTournamentsLiveIncompleteFails(t *testing.T) {
	for name, tt := range map[string]struct {
		url, body string
		requests  int
	}{
		"not listed": {liveListing, `{"data":[]}`, 1},
		"no match":   {liveDetail, `{"data":{"type":"tournament","id":"tour-x"}}`, 2},
		"no asset":   {liveMatch, `{"data":{"type":"match","id":"match-y"}}`, 3},
		"telemetry":  {liveAsset, `[]`, 4},
	} {
		t.Run(name, func(t *testing.T) {
			m := &mockTransport{bodies: liveBodies()}
			m.bodies[tt.url] = tt.body
			code, stdout, stderr := runMock(m, fakeKey, "tournaments", "--live", "--tournament-id", "tour-x", "--data-dir", t.TempDir(), "--run-id", "demo")
			if code != exitError || !strings.Contains(stderr, "incomplete") || len(m.requests) != tt.requests {
				t.Errorf("exit %d, %d requests, stderr %q", code, len(m.requests), stderr)
			}
			wantQuiet(t, stdout+stderr)
		})
	}
}

func TestTournamentsLiveArguments(t *testing.T) {
	for name, tt := range map[string]struct {
		key  string
		args []string
		want int
	}{
		"no tournament":     {fakeKey, []string{"--live"}, exitUsage},
		"unsafe tournament": {fakeKey, []string{"--live", "--tournament-id", "../tour-x"}, exitUsage},
		"not live":          {fakeKey, []string{"--tournament-id", "tour-x"}, exitUsage},
		"no key":            {"", []string{"--live", "--tournament-id", "tour-x"}, exitError},
	} {
		t.Run(name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "data")
			m := &mockTransport{bodies: liveBodies()}
			code, _, stderr := runMock(m, tt.key, append([]string{"tournaments", "--data-dir", data, "--run-id", "demo"}, tt.args...)...)
			if code != tt.want || stderr == "" || len(m.requests) != 0 {
				t.Errorf("exit %d, %d requests, stderr %q", code, len(m.requests), stderr)
			}
			if _, err := os.Stat(data); !os.IsNotExist(err) {
				t.Errorf("wrote files (%v)", err)
			}
		})
	}
}
