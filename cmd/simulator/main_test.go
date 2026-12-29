package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/simulator"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time { return c.now }

func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if d > 0 {
		c.now = c.now.Add(d)
	}
	return ctx.Err()
}

func dataRoot(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	store := storage.New(dir)
	if err := store.Prepare("steam"); err != nil {
		t.Fatal(err)
	}
	match := []byte(`{"data":{"type":"match","id":"m1"}}`)
	telemetry := []byte(`[{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"},{"_T":"LogMatchEnd","_D":"2026-12-01T00:00:30Z"}]`)
	m, tel := storage.DigestOf(match), storage.DigestOf(telemetry)
	if err := store.Publish(match, telemetry, storage.Manifest{
		SchemaVersion: storage.SchemaVersion, Shard: "steam", MatchID: "m1", FetchedAt: time.Unix(1, 0).UTC(),
		MatchBytes: m.Bytes, TelemetryBytes: tel.Bytes, MatchSHA256: m.SHA256, TelemetrySHA256: tel.SHA256,
		TelemetryVerification: storage.VerifiedByAssetLink, Status: storage.StatusComplete,
	}); err != nil {
		t.Fatal(err)
	}
	return dir
}

func runCLI(ctx context.Context, args ...string) (code int, output string) {
	var buf bytes.Buffer
	code = run(ctx, args, &buf, &buf, &fakeClock{now: time.Unix(1000, 0)})
	return code, buf.String()
}

func readJSON(t *testing.T, path string, value any) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, value); err != nil {
		t.Fatal(err)
	}
}

func TestReplayWritesManifestRecordsAndReport(t *testing.T) {
	data, out := dataRoot(t), filepath.Join(t.TempDir(), "out")
	args := []string{"--source", "steam", "--match-id", "m1", "--data-dir", data, "--out-dir", out, "--speed", "10"}
	if code, output := runCLI(context.Background(), args...); code != exitOK {
		t.Fatalf("exit %d: %s", code, output)
	}
	var manifest simulator.Manifest
	var report simulator.Report
	readJSON(t, filepath.Join(out, manifestFile), &manifest)
	readJSON(t, filepath.Join(out, reportFile), &report)
	if report.Status != simulator.StatusComplete || report.SentCount != 2 || report.ElapsedSeconds != 3 || report.SnapshotID != manifest.SnapshotID {
		t.Errorf("report = %+v", report)
	}
	records, err := os.ReadFile(filepath.Join(out, recordsFile))
	if err != nil || bytes.Count(records, []byte("\n")) != 4 {
		t.Errorf("records = %s, err = %v", records, err)
	}
	if code, _ := runCLI(context.Background(), args...); code != exitError {
		t.Errorf("an existing output directory: exit %d", code)
	}
}

func TestCanceledReplayIsReportedAsFailed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out := filepath.Join(t.TempDir(), "out")
	code, _ := runCLI(ctx, "--source", "steam", "--match-id", "m1", "--data-dir", dataRoot(t), "--out-dir", out)
	var report simulator.Report
	readJSON(t, filepath.Join(out, reportFile), &report)
	if code != exitError || report.Status != simulator.StatusFailed || report.Reason != simulator.ReasonCanceled {
		t.Errorf("exit %d, report = %+v", code, report)
	}
}

// CR-008-02: the kernel resolves link/../out inside Bronze, Clean does not.
func TestOutputThroughSymlinkParent(t *testing.T) {
	for _, exists := range []bool{true, false} {
		data, work := dataRoot(t), t.TempDir()
		if err := os.Symlink(filepath.Join(data, "bronze", "matches"), filepath.Join(work, "link")); err != nil {
			t.Skip(err)
		}
		out, want := filepath.Join(work, "out"), exitOK
		if exists {
			want = exitError
			if err := os.Mkdir(out, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		raw := work + "/link/../out" // not Join, which would clean it
		code, output := runCLI(context.Background(), "--source", "steam", "--match-id", "m1", "--data-dir", data, "--out-dir", raw)
		if code != want {
			t.Errorf("exists %v: exit %d, want %d: %s", exists, code, want, output)
		}
		if _, err := os.Lstat(filepath.Join(data, "bronze", "out")); !os.IsNotExist(err) {
			t.Errorf("exists %v: Bronze has an output directory: %v", exists, err)
		}
		files := 3
		if exists {
			files = 0
		}
		if entries, err := os.ReadDir(out); err != nil || len(entries) != files {
			t.Errorf("exists %v: %d files in work/out, want %d, err = %v", exists, len(entries), files, err)
		}
	}
}

func TestOutputFromSymlinkedWorkingDirectory(t *testing.T) {
	data := dataRoot(t)
	matches, link := filepath.Join(data, "bronze", "matches"), filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(matches, link); err != nil {
		t.Skip(err)
	}
	old, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(link); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(old); err != nil {
			t.Error(err)
		}
	})
	t.Setenv("PWD", link) // Getwd returns it
	code, output := runCLI(context.Background(), "--source", "steam", "--match-id", "m1", "--data-dir", data, "--out-dir", "out")
	if code != exitError {
		t.Errorf("exit %d: %s", code, output)
	}
	if _, err := os.Lstat(filepath.Join(matches, "out")); !os.IsNotExist(err) {
		t.Errorf("Bronze has an output directory: %v", err)
	}
}

func TestBadArguments(t *testing.T) {
	data := dataRoot(t)
	out := filepath.Join(t.TempDir(), "out")
	for name, tc := range map[string]struct {
		args []string
		code int
	}{
		"nothing":          {nil, exitUsage},
		"no output":        {[]string{"--source", "steam", "--match-id", "m1", "--data-dir", data}, exitUsage},
		"zero speed":       {[]string{"--source", "steam", "--match-id", "m1", "--data-dir", data, "--out-dir", out, "--speed", "0"}, exitUsage},
		"no evidence":      {[]string{"--source", "tournament", "--shard", "tournament", "--match-id", "m1", "--data-dir", data, "--out-dir", out}, exitUsage},
		"unknown match":    {[]string{"--source", "steam", "--match-id", "m2", "--data-dir", data, "--out-dir", out}, exitError},
		"output in Bronze": {[]string{"--source", "steam", "--match-id", "m1", "--data-dir", data, "--out-dir", filepath.Join(data, "bronze", "out")}, exitError},
	} {
		if code, output := runCLI(context.Background(), tc.args...); code != tc.code {
			t.Errorf("%s: exit %d, want %d: %s", name, code, tc.code, output)
		}
	}
	for _, path := range []string{out, filepath.Join(data, "bronze", "out")} {
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			t.Errorf("a refused run left output: %v", err)
		}
	}
}
