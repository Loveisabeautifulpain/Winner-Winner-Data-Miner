package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
)

func TestTournamentsCommandIsDisabled(t *testing.T) {
	data := t.TempDir()
	m := &mockTransport{}
	args := []string{"tournaments", "--data-dir", data, "--run-id", "demo"}
	code, stdout, stderr := runMock(m, fakeKey, args...)
	if code != exitError || !strings.Contains(stderr, "live access is disabled") || len(m.requests) != 0 {
		t.Errorf("exit %d, %d requests, stderr %q", code, len(m.requests), stderr)
	}
	raw, err := os.ReadFile(filepath.Join(data, "runs", "demo", "capability.json"))
	if err != nil || strings.Count(string(raw), `"live_disabled": 1`) != 12 {
		t.Errorf("matrix (%v):\n%s", err, raw)
	}
	if strings.Contains(stdout+stderr+string(raw), fakeKey) {
		t.Error("key leaked")
	}
	if code, _, stderr := runMock(m, fakeKey, args...); code != exitError || !strings.Contains(stderr, "already exists") {
		t.Errorf("second run: exit %d, stderr %q", code, stderr)
	}
	if code, _, _ := runMock(m, fakeKey, "tournaments", "--data-dir", data); code != exitUsage {
		t.Errorf("no run ID: exit %d", code)
	}
}

// CR-005-01: a snapshot found through a mock never causes a download.
func TestCollectMockSnapshotSendsNothing(t *testing.T) {
	const shard = "tournament"
	bodies := map[string]string{
		"https://api.pubg.com/shards/tournament/matches/m1": matchFixture,
		"https://api.pubg.com/shards/steam/matches/m1":      matchFixture,
		"https://example.invalid/m1?sig=SECRET":             telemetryFixture,
	}
	mock := discovery.BuildRecords(shard, discovery.SourceTournamentMock, []string{"m1"}, fixedNow())
	steam := discovery.BuildRecords("steam", discovery.SourceIDsFile, []string{"m1"}, fixedNow())
	twice := append(discovery.BuildRecords(shard, discovery.SourceIDsFile, []string{"m1"}, fixedNow()), mock...)

	overwrite := func(kind string) func(*testing.T, string) {
		return func(t *testing.T, data string) {
			if err := os.WriteFile(filepath.Join(data, "bronze", kind, shard, "m1.json"), []byte("{}"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	remove := func(kind string) func(*testing.T, string) {
		return func(t *testing.T, data string) {
			if err := os.Remove(filepath.Join(data, "bronze", kind, shard, "m1.json")); err != nil {
				t.Fatal(err)
			}
		}
	}
	removeAll := func(t *testing.T, data string) {
		if err := os.RemoveAll(filepath.Join(data, "bronze")); err != nil {
			t.Fatal(err)
		}
	}
	for name, tt := range map[string]struct {
		damage   func(*testing.T, string)
		records  []discovery.Record
		code     int
		requests int
	}{
		"good pair":             {nil, mock, exitOK, 0},
		"good pair with Steam":  {nil, append(steam[:1:1], mock...), exitOK, 2},
		"no pair":               {removeAll, mock, exitError, 0},
		"no pair with Steam":    {removeAll, append(steam[:1:1], mock...), exitError, 0},
		"also from another":     {removeAll, twice, exitError, 0},
		"no match":              {remove("matches"), mock, exitError, 0},
		"no telemetry":          {remove("telemetry"), mock, exitError, 0},
		"no manifest":           {remove("manifests"), mock, exitError, 0},
		"damaged match":         {overwrite("matches"), mock, exitError, 0},
		"damaged telemetry":     {overwrite("telemetry"), mock, exitError, 0},
		"damaged manifest":      {overwrite("manifests"), mock, exitError, 0},
		"Steam alone unchanged": {removeAll, steam, exitOK, 2},
	} {
		t.Run(name, func(t *testing.T) {
			data := t.TempDir()
			collect := func(runID string, records []discovery.Record) (*mockTransport, int, string) {
				snapshot, err := discovery.WriteSnapshot(data, runID, records)
				if err != nil {
					t.Fatal(err)
				}
				m := &mockTransport{bodies: bodies}
				code, stdout, stderr := runMock(m, fakeKey, "collect", "--snapshot", snapshot, "--data-dir", data, "--run-id", runID)
				return m, code, stdout + stderr
			}
			// Store the pair as if an explicit ID had been collected.
			seed := discovery.BuildRecords(shard, discovery.SourceIDsFile, []string{"m1"}, fixedNow())
			if _, code, out := collect("seed", seed); code != exitOK {
				t.Fatalf("seed: exit %d: %s", code, out)
			}
			if tt.damage != nil {
				tt.damage(t, data)
			}

			m, code, out := collect("demo", tt.records)
			if code != tt.code || len(m.requests) != tt.requests {
				t.Errorf("exit %d, want %d; %d requests, want %d; output %q", code, tt.code, len(m.requests), tt.requests, out)
			}
			for _, req := range m.requests {
				if strings.Contains(req.URL.Path, "/shards/"+shard+"/") {
					t.Error("requested a mock match")
				}
			}
			_, err := os.Stat(filepath.Join(data, "runs", "demo", "results.jsonl"))
			if refused := os.IsNotExist(err); refused != (tt.code == exitError) {
				t.Errorf("results.jsonl: %v", err)
			}
			if tt.code == exitError && !strings.Contains(out, "live access is disabled") {
				t.Errorf("output %q", out)
			}
			if strings.Contains(out, "SECRET") || strings.Contains(out, fakeKey) {
				t.Error("secret leaked")
			}
		})
	}
}
