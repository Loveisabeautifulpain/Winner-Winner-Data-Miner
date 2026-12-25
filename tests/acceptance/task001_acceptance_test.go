package acceptance

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

var (
	repoRoot     string
	collectorBin string
	goBinPath    string
)

type idRecord struct {
	Shard        string `json:"shard"`
	MatchID      string `json:"match_id"`
	Source       string `json:"source"`
	DiscoveredAt string `json:"discovered_at"`
}

type cmdResult struct {
	ExitCode int
	Stdout   string
	Stderr   string
}

func TestMain(m *testing.M) {
	wd, err := os.Getwd()
	if err != nil {
		fmt.Fprintf(os.Stderr, "acceptance setup: getwd: %v\n", err)
		os.Exit(1)
	}
	root, err := findRepoRoot(wd)
	if err != nil {
		fmt.Fprintf(os.Stderr, "acceptance setup: %v\n", err)
		os.Exit(1)
	}
	repoRoot = root
	goBinPath = filepath.Join(runtime.GOROOT(), "bin", "go")
	if _, err := os.Stat(goBinPath); err != nil {
		goBinPath = "go"
	}

	tmpDir, err := os.MkdirTemp("", "wwdm-acceptance-bin-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "acceptance setup: mkdirtemp: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	collectorBin = filepath.Join(tmpDir, "collector")
	if runtime.GOOS == "windows" {
		collectorBin += ".exe"
	}

	buildCmd := exec.Command(goBinPath, "build", "-o", collectorBin, "./cmd/collector")
	buildCmd.Dir = repoRoot
	var stderr bytes.Buffer
	buildCmd.Stderr = &stderr
	if err := buildCmd.Run(); err != nil {
		fmt.Fprintf(os.Stderr, "acceptance setup: go build ./cmd/collector failed: %v\n%s\n", err, stderr.String())
		os.Exit(1)
	}

	os.Exit(m.Run())
}

func findRepoRoot(start string) (string, error) {
	dir := start
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod not found starting from %s", start)
		}
		dir = parent
	}
}

func scrubbedEnv(extra ...string) []string {
	var env []string
	for _, kv := range os.Environ() {
		upper := strings.ToUpper(kv)
		key := upper
		if idx := strings.IndexByte(upper, '='); idx >= 0 {
			key = upper[:idx]
		}
		if strings.Contains(key, "PUBG") ||
			strings.Contains(key, "API_KEY") ||
			strings.Contains(key, "SECRET") ||
			strings.Contains(key, "TOKEN") {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, extra...)
	return env
}

func runCollector(t *testing.T, workDir string, extraEnv []string, args ...string) cmdResult {
	t.Helper()
	cmd := exec.Command(collectorBin, args...)
	if workDir != "" {
		cmd.Dir = workDir
	} else {
		cmd.Dir = repoRoot
	}
	cmd.Env = scrubbedEnv(extraEnv...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	exitCode := 0
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			exitCode = exitErr.ExitCode()
		} else {
			t.Fatalf("failed to execute collector binary: %v", err)
		}
	}
	return cmdResult{
		ExitCode: exitCode,
		Stdout:   stdout.String(),
		Stderr:   stderr.String(),
	}
}

func writeFixtureFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write fixture %s: %v", path, err)
	}
	return path
}

func parseAndValidateJSONL(t *testing.T, path string, before, after time.Time) []idRecord {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read snapshot %s: %v", path, err)
	}
	if len(raw) == 0 {
		return nil
	}

	// Trim single trailing newline if present, then split lines.
	trimmed := strings.TrimSuffix(string(raw), "\n")
	lines := strings.Split(trimmed, "\n")

	expectedKeys := map[string]bool{
		"shard":         true,
		"match_id":      true,
		"source":        true,
		"discovered_at": true,
	}

	var records []idRecord
	for i, line := range lines {
		if strings.TrimSpace(line) == "" {
			t.Errorf("line %d in %s is unexpectedly blank", i+1, path)
			continue
		}
		var rawObj map[string]any
		if err := json.Unmarshal([]byte(line), &rawObj); err != nil {
			t.Fatalf("line %d is not valid JSON object: %v (line=%q)", i+1, err, line)
		}
		for k := range expectedKeys {
			if _, ok := rawObj[k]; !ok {
				t.Errorf("line %d missing required key %q: %s", i+1, k, line)
			}
		}
		for k := range rawObj {
			if !expectedKeys[k] {
				t.Errorf("line %d has unexpected key %q: %s", i+1, k, line)
			}
		}

		var rec idRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("line %d decode into idRecord failed: %v", i+1, err)
		}

		parsedTime, err := time.Parse(time.RFC3339Nano, rec.DiscoveredAt)
		if err != nil {
			t.Errorf("line %d discovered_at %q is not valid RFC3339: %v", i+1, rec.DiscoveredAt, err)
		} else {
			_, offset := parsedTime.Zone()
			if offset != 0 {
				t.Errorf("line %d discovered_at %q is not UTC (offset=%d)", i+1, rec.DiscoveredAt, offset)
			}
			if !strings.HasSuffix(rec.DiscoveredAt, "Z") && !strings.HasSuffix(rec.DiscoveredAt, "+00:00") {
				t.Errorf("line %d discovered_at %q does not explicitly encode UTC suffix", i+1, rec.DiscoveredAt)
			}
			if parsedTime.Before(before.Add(-2*time.Second)) || parsedTime.After(after.Add(2*time.Second)) {
				t.Errorf("line %d discovered_at %q outside execution window [%s, %s]",
					i+1, rec.DiscoveredAt, before.Format(time.RFC3339Nano), after.Format(time.RFC3339Nano))
			}
		}

		records = append(records, rec)
	}
	return records
}

func assertNoSnapshotPublished(t *testing.T, dataDir, runID string) {
	t.Helper()
	snapshotPath := filepath.Join(dataDir, "runs", runID, "ids.jsonl")
	if _, err := os.Stat(snapshotPath); err == nil {
		content, _ := os.ReadFile(snapshotPath)
		t.Errorf("expected no snapshot at %s, but file exists (%d bytes): %q", snapshotPath, len(content), string(content))
	} else if !os.IsNotExist(err) {
		// e.g. invalid path component on OS is fine if stat fails, otherwise report
		t.Logf("stat(%s) returned non-NotExist error: %v", snapshotPath, err)
	}

	runsDir := filepath.Join(dataDir, "runs")
	if entries, err := os.ReadDir(runsDir); err == nil {
		for _, e := range entries {
			if strings.Contains(e.Name(), ".tmp") || strings.HasPrefix(e.Name(), ".") {
				t.Errorf("leftover temp entry %q found in %s", e.Name(), runsDir)
			}
		}
	}
	runDir := filepath.Join(dataDir, "runs", runID)
	if entries, err := os.ReadDir(runDir); err == nil {
		if len(entries) > 0 {
			var names []string
			for _, e := range entries {
				names = append(names, e.Name())
			}
			t.Errorf("leftover files found in failed run dir %s: %v", runDir, names)
		}
	}
}

// AT-01: AC1 — Minimal Samples JSON fixture produces m1 then m2 with samples_file and UTC timestamp.
func TestAC1_SamplesFixtureMinimal(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	samplesJSON := `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","id":"m1"},{"type":"match","id":"m2"}]}}}}`
	inputPath := writeFixtureFile(t, tmp, "samples.json", samplesJSON)

	before := time.Now().UTC()
	res := runCollector(t, tmp, nil,
		"discover", "--shard", "steam", "--input", inputPath, "--data-dir", dataDir, "--run-id", "demo",
	)
	after := time.Now().UTC()

	if res.ExitCode != 0 {
		t.Fatalf("expected exit 0, got %d; stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
	}

	snapshotPath := filepath.Join(dataDir, "runs", "demo", "ids.jsonl")
	records := parseAndValidateJSONL(t, snapshotPath, before, after)

	if len(records) != 2 {
		t.Fatalf("expected 2 records, got %d: %+v", len(records), records)
	}
	wantIDs := []string{"m1", "m2"}
	for i, wantID := range wantIDs {
		if records[i].MatchID != wantID {
			t.Errorf("record[%d].match_id = %q, want %q", i, records[i].MatchID, wantID)
		}
		if records[i].Shard != "steam" {
			t.Errorf("record[%d].shard = %q, want %q", i, records[i].Shard, "steam")
		}
		if records[i].Source != "samples_file" {
			t.Errorf("record[%d].source = %q, want %q", i, records[i].Source, "samples_file")
		}
	}
}

// AT-02: AC1 — IDs file input produces m1 then m2 with ids_file source and UTC timestamp.
func TestAC1_IDsFileInput(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\nm2\n")

	before := time.Now().UTC()
	res := runCollector(t, tmp, nil,
		"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "demo-ids",
	)
	after := time.Now().UTC()

	if res.ExitCode != 0 {
		t.Fatalf("expected exit 0, got %d; stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
	}

	snapshotPath := filepath.Join(dataDir, "runs", "demo-ids", "ids.jsonl")
	records := parseAndValidateJSONL(t, snapshotPath, before, after)

	if len(records) != 2 {
		t.Fatalf("expected 2 records, got %d: %+v", len(records), records)
	}
	wantIDs := []string{"m1", "m2"}
	for i, wantID := range wantIDs {
		if records[i].MatchID != wantID {
			t.Errorf("record[%d].match_id = %q, want %q", i, records[i].MatchID, wantID)
		}
		if records[i].Shard != "steam" {
			t.Errorf("record[%d].shard = %q, want %q", i, records[i].Shard, "steam")
		}
		if records[i].Source != "ids_file" {
			t.Errorf("record[%d].source = %q, want %q", i, records[i].Source, "ids_file")
		}
	}
}

// AT-03: AC1 — Non-alphabetical first-occurrence ordering preserved deterministically for both inputs.
func TestAC1_FirstOccurrenceOrdering(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	wantOrder := []string{"z_last", "a_first", "m_mid", "b_second"}

	samplesJSON := `{"data":{"type":"sample","relationships":{"matches":{"data":[
		{"type":"match","id":"z_last"},
		{"type":"match","id":"a_first"},
		{"type":"match","id":"m_mid"},
		{"type":"match","id":"z_last"},
		{"type":"match","id":"b_second"},
		{"type":"match","id":"a_first"},
		{"type":"match","id":"m_mid"}
	]}}}}`
	samplesPath := writeFixtureFile(t, tmp, "order_samples.json", samplesJSON)
	idsPath := writeFixtureFile(t, tmp, "order_ids.txt", "z_last\na_first\nm_mid\nz_last\nb_second\na_first\nm_mid\n")

	cases := []struct {
		name       string
		flag       string
		inputPath  string
		wantSource string
	}{
		{"samples_file", "--input", samplesPath, "samples_file"},
		{"ids_file", "--ids", idsPath, "ids_file"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for attempt := 0; attempt < 3; attempt++ {
				runID := fmt.Sprintf("order-%s-%d", tc.name, attempt)
				before := time.Now().UTC()
				res := runCollector(t, tmp, nil,
					"discover", "--shard", "steam", tc.flag, tc.inputPath, "--data-dir", dataDir, "--run-id", runID,
				)
				after := time.Now().UTC()
				if res.ExitCode != 0 {
					t.Fatalf("attempt %d: expected exit 0, got %d; stderr=%q", attempt, res.ExitCode, res.Stderr)
				}
				records := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", runID, "ids.jsonl"), before, after)
				if len(records) != len(wantOrder) {
					t.Fatalf("attempt %d: got %d records, want %d", attempt, len(records), len(wantOrder))
				}
				for i, wantID := range wantOrder {
					if records[i].MatchID != wantID {
						t.Errorf("attempt %d: record[%d] = %q, want %q", attempt, i, records[i].MatchID, wantID)
					}
					if records[i].Source != tc.wantSource {
						t.Errorf("attempt %d: record[%d].source = %q, want %q", attempt, i, records[i].Source, tc.wantSource)
					}
				}
			}
		})
	}
}

// AT-05: AC1 — Exact `go run ./cmd/collector discover ...` invocation from repository root.
func TestAC1_GoRunInvocationFromRepoRoot(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	samplesJSON := `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","id":"m1"},{"type":"match","id":"m2"}]}}}}`
	inputPath := writeFixtureFile(t, tmp, "samples.json", samplesJSON)

	before := time.Now().UTC()
	cmd := exec.Command(goBinPath, "run", "./cmd/collector",
		"discover", "--shard", "steam", "--input", inputPath, "--data-dir", dataDir, "--run-id", "demo",
	)
	cmd.Dir = repoRoot
	cmd.Env = scrubbedEnv()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("go run ./cmd/collector failed: %v\nstdout=%q\nstderr=%q", err, stdout.String(), stderr.String())
	}
	after := time.Now().UTC()

	records := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", "demo", "ids.jsonl"), before, after)
	if len(records) != 2 || records[0].MatchID != "m1" || records[1].MatchID != "m2" {
		t.Fatalf("unexpected records from go run invocation: %+v", records)
	}
}

// AT-06 & AT-07: AC2 — Duplicate IDs, blank lines, whitespace-only lines, surrounding spaces/tabs, and CRLF.
func TestAC2_DuplicatesBlankLinesAndWhitespace(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	content := "\r\n   \t  \r\n  m2 \t\r\n\n\tm1  \n  m2  \r\n   \n\tm3\t\r\nm1\n\n"
	idsPath := writeFixtureFile(t, tmp, "messy_ids.txt", content)

	before := time.Now().UTC()
	res := runCollector(t, tmp, nil,
		"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "trim-dedup",
	)
	after := time.Now().UTC()

	if res.ExitCode != 0 {
		t.Fatalf("expected exit 0, got %d; stderr=%q", res.ExitCode, res.Stderr)
	}

	records := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", "trim-dedup", "ids.jsonl"), before, after)
	want := []string{"m2", "m1", "m3"}
	if len(records) != len(want) {
		t.Fatalf("got %d records (%+v), want %v", len(records), records, want)
	}
	for i, w := range want {
		if records[i].MatchID != w {
			t.Errorf("record[%d].match_id = %q, want %q", i, records[i].MatchID, w)
		}
	}
}

// AT-08: AC2 — Empty valid inputs produce an empty (0-byte) ids.jsonl file and exit 0.
func TestAC2_EmptyValidInputs(t *testing.T) {
	cases := []struct {
		name    string
		flag    string
		file    string
		content string
	}{
		{
			name:    "samples_empty_array",
			flag:    "--input",
			file:    "empty_samples.json",
			content: `{"data":{"type":"sample","relationships":{"matches":{"data":[]}}}}`,
		},
		{
			name:    "ids_zero_bytes",
			flag:    "--ids",
			file:    "empty_ids.txt",
			content: "",
		},
		{
			name:    "ids_whitespace_only",
			flag:    "--ids",
			file:    "blank_ids.txt",
			content: "\n  \t \r\n\n   \n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			dataDir := filepath.Join(tmp, "data")
			inputPath := writeFixtureFile(t, tmp, tc.file, tc.content)

			res := runCollector(t, tmp, nil,
				"discover", "--shard", "steam", tc.flag, inputPath, "--data-dir", dataDir, "--run-id", tc.name,
			)
			if res.ExitCode != 0 {
				t.Fatalf("expected exit 0 for %s, got %d; stderr=%q", tc.name, res.ExitCode, res.Stderr)
			}

			snapshotPath := filepath.Join(dataDir, "runs", tc.name, "ids.jsonl")
			info, err := os.Stat(snapshotPath)
			if err != nil {
				t.Fatalf("expected empty snapshot file %s to exist: %v", snapshotPath, err)
			}
			if info.Size() != 0 {
				raw, _ := os.ReadFile(snapshotPath)
				t.Errorf("expected 0-byte file for %s, got %d bytes: %q", tc.name, info.Size(), string(raw))
			}
		})
	}
}

// AT-09: AC2 — Malformed JSON returns nonzero and publishes no snapshot.
func TestAC2_MalformedJSON(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{"syntax_error", `{invalid json`},
		{"truncated", `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"}`},
		{"root_array", `[{"type":"match","id":"m1"}]`},
		{"root_string", `"samples"`},
		{"empty_file", ``},
		{"trailing_garbage", `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}}} trailing`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			dataDir := filepath.Join(tmp, "data")
			inputPath := writeFixtureFile(t, tmp, tc.name+".json", tc.content)

			res := runCollector(t, tmp, nil,
				"discover", "--shard", "steam", "--input", inputPath, "--data-dir", dataDir, "--run-id", "bad-"+tc.name,
			)
			if res.ExitCode == 0 {
				t.Errorf("expected nonzero exit for %s, got 0; stdout=%q", tc.name, res.Stdout)
			}
			assertNoSnapshotPublished(t, dataDir, "bad-"+tc.name)
		})
	}
}

// AT-10: AC2 — Missing matches structures return nonzero and publish no snapshot.
func TestAC2_MissingMatches(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{"empty_object", `{}`},
		{"null_data", `{"data":null}`},
		{"empty_data", `{"data":{}}`},
		{"missing_matches", `{"data":{"type":"sample","relationships":{}}}`},
		{"null_matches", `{"data":{"type":"sample","relationships":{"matches":null}}}`},
		{"missing_matches_data", `{"data":{"type":"sample","relationships":{"matches":{}}}}`},
		{"null_matches_data", `{"data":{"type":"sample","relationships":{"matches":{"data":null}}}}`},
		{"non_array_matches_data", `{"data":{"type":"sample","relationships":{"matches":{"data":"m1"}}}}`},
		{"match_item_missing_id", `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match"}]}}}}`},
		{"match_item_empty_id", `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":""}]}}}}`},
		{"match_item_numeric_id", `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":123}]}}}}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			dataDir := filepath.Join(tmp, "data")
			inputPath := writeFixtureFile(t, tmp, tc.name+".json", tc.content)

			res := runCollector(t, tmp, nil,
				"discover", "--shard", "steam", "--input", inputPath, "--data-dir", dataDir, "--run-id", "missing-"+tc.name,
			)
			if res.ExitCode == 0 {
				t.Errorf("expected nonzero exit for %s, got 0; stdout=%q", tc.name, res.Stdout)
			}
			assertNoSnapshotPublished(t, dataDir, "missing-"+tc.name)
		})
	}
}

// AT-11: AC2 — Unsafe match IDs rejected for both Samples JSON and IDs file (includes non-ASCII and backslashes).
func TestAC2_UnsafeMatchIDs(t *testing.T) {
	unsafeIDs := []struct {
		name string
		id   string
	}{
		{"dotdot_slash", "../evil"},
		{"deep_traversal", "../../etc/passwd"},
		{"forward_slash", "a/b"},
		{"backslash", `a\b`},
		{"windows_traversal", `..\evil`},
		{"double_dot", ".."},
		{"single_dot", "."},
		{"internal_space", "m1 m2"},
		{"dot_extension", "m1.json"},
		{"semicolon", "m1;rm"},
		{"dollar", "m1$var"},
		{"colon", "m1:2"},
		{"non_ascii_accent", "m1_é"},
		{"non_ascii_vietnamese", "m1_tiếng_việt"},
		{"null_byte", "m1\x00m2"},
	}

	for _, tc := range unsafeIDs {
		t.Run("ids_"+tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			dataDir := filepath.Join(tmp, "data")
			idsPath := writeFixtureFile(t, tmp, "unsafe.txt", tc.id+"\n")

			res := runCollector(t, tmp, nil,
				"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "unsafe-ids-"+tc.name,
			)
			if res.ExitCode == 0 {
				t.Errorf("expected nonzero exit for unsafe match_id %q (ids_file), got 0", tc.id)
			}
			assertNoSnapshotPublished(t, dataDir, "unsafe-ids-"+tc.name)
		})

		t.Run("samples_"+tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			dataDir := filepath.Join(tmp, "data")
			encodedID, err := json.Marshal(tc.id)
			if err != nil {
				t.Fatalf("marshal id: %v", err)
			}
			samplesJSON := fmt.Sprintf(`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":%s}]}}}}`, string(encodedID))
			samplesPath := writeFixtureFile(t, tmp, "unsafe.json", samplesJSON)

			res := runCollector(t, tmp, nil,
				"discover", "--shard", "steam", "--input", samplesPath, "--data-dir", dataDir, "--run-id", "unsafe-samples-"+tc.name,
			)
			if res.ExitCode == 0 {
				t.Errorf("expected nonzero exit for unsafe match_id %q (samples_file), got 0", tc.id)
			}
			assertNoSnapshotPublished(t, dataDir, "unsafe-samples-"+tc.name)
		})
	}
}

// AT-12: AC2 — Unsafe run IDs and path traversal attempts rejected with nothing written outside data root.
func TestAC2_UnsafeRunIDsAndPathTraversal(t *testing.T) {
	unsafeRunIDs := []struct {
		name  string
		runID string
	}{
		{"parent_escape", "../escape"},
		{"double_parent_escape", "../../outside"},
		{"forward_slash", "a/b"},
		{"backslash", `a\b`},
		{"windows_escape", `..\escape`},
		{"double_dot", ".."},
		{"single_dot", "."},
		{"space", "run 1"},
		{"dot", "run.1"},
		{"dollar", "run$1"},
		{"non_ascii", "run_é"},
		{"empty", ""},
	}

	for _, tc := range unsafeRunIDs {
		t.Run(tc.name, func(t *testing.T) {
			parentTmp := t.TempDir()
			dataDir := filepath.Join(parentTmp, "data")
			idsPath := writeFixtureFile(t, parentTmp, "ids.txt", "m1\n")

			res := runCollector(t, parentTmp, nil,
				"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", tc.runID,
			)
			if res.ExitCode == 0 {
				t.Errorf("expected nonzero exit for unsafe run_id %q, got 0", tc.runID)
			}

			// Verify nothing was created outside dataDir (e.g., escape/ids.jsonl or outside/ids.jsonl).
			for _, escapedPath := range []string{
				filepath.Join(parentTmp, "escape", "ids.jsonl"),
				filepath.Join(parentTmp, "outside", "ids.jsonl"),
				filepath.Join(dataDir, "escape", "ids.jsonl"),
				filepath.Join(dataDir, "ids.jsonl"),
				filepath.Join(dataDir, "runs", "ids.jsonl"),
			} {
				if _, err := os.Stat(escapedPath); err == nil {
					t.Errorf("path traversal wrote unexpected file at %s", escapedPath)
				}
			}
		})
	}
}

// AT-13: AC2 — Unsafe shard values rejected and publish no snapshot.
func TestAC2_UnsafeShards(t *testing.T) {
	unsafeShards := []struct {
		name  string
		shard string
	}{
		{"traversal", "../steam"},
		{"forward_slash", "steam/pc"},
		{"backslash", `steam\pc`},
		{"double_dot", ".."},
		{"single_dot", "."},
		{"space", "steam pc"},
		{"dot", "steam.pc"},
		{"non_ascii", "steam_é"},
		{"empty", ""},
	}

	for _, tc := range unsafeShards {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			dataDir := filepath.Join(tmp, "data")
			idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

			res := runCollector(t, tmp, nil,
				"discover", "--shard", tc.shard, "--ids", idsPath, "--data-dir", dataDir, "--run-id", "shard-"+tc.name,
			)
			if res.ExitCode == 0 {
				t.Errorf("expected nonzero exit for unsafe shard %q, got 0", tc.shard)
			}
			assertNoSnapshotPublished(t, dataDir, "shard-"+tc.name)
		})
	}
}

// AT-14: AC2 — Mutually exclusive input flags, missing required flags, nonexistent files, and unknown commands.
func TestAC2_InputFlagsAndCLIErrors(t *testing.T) {
	tmp := t.TempDir()
	samplesPath := writeFixtureFile(t, tmp, "samples.json",
		`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}}}`)
	idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

	cases := []struct {
		name  string
		runID string
		args  []string
	}{
		{
			name:  "both_input_and_ids",
			runID: "both-flags",
			args:  []string{"discover", "--shard", "steam", "--input", samplesPath, "--ids", idsPath, "--run-id", "both-flags"},
		},
		{
			name:  "neither_input_nor_ids",
			runID: "no-input",
			args:  []string{"discover", "--shard", "steam", "--run-id", "no-input"},
		},
		{
			name:  "missing_shard",
			runID: "no-shard",
			args:  []string{"discover", "--ids", idsPath, "--run-id", "no-shard"},
		},
		{
			name:  "missing_run_id",
			runID: "missing-run-id",
			args:  []string{"discover", "--shard", "steam", "--ids", idsPath},
		},
		{
			name:  "nonexistent_samples_file",
			runID: "missing-samples",
			args:  []string{"discover", "--shard", "steam", "--input", filepath.Join(tmp, "does-not-exist.json"), "--run-id", "missing-samples"},
		},
		{
			name:  "nonexistent_ids_file",
			runID: "missing-ids",
			args:  []string{"discover", "--shard", "steam", "--ids", filepath.Join(tmp, "does-not-exist.txt"), "--run-id", "missing-ids"},
		},
		{
			name:  "unknown_subcommand",
			runID: "unknown-cmd",
			args:  []string{"fetch", "--shard", "steam", "--ids", idsPath, "--run-id", "unknown-cmd"},
		},
		{
			name:  "no_args",
			runID: "no-args",
			args:  []string{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := filepath.Join(tmp, "data-"+tc.name)
			args := append([]string{}, tc.args...)
			if len(args) > 0 && args[0] == "discover" {
				args = append(args, "--data-dir", dataDir)
			}
			res := runCollector(t, tmp, nil, args...)
			if res.ExitCode == 0 {
				t.Errorf("expected nonzero exit for %s, got 0; stdout=%q", tc.name, res.Stdout)
			}
			assertNoSnapshotPublished(t, dataDir, tc.runID)
		})
	}
}

// AT-15 (Independent EC2): AC2 — Mid-stream invalid ID after valid IDs must not publish partial snapshot or temp files.
func TestAC2_NoPartialSnapshotOnMidStreamFailure(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")

	samplesPath := writeFixtureFile(t, tmp, "midstream.json",
		`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","id":"m2"},{"type":"match","id":"m3"},{"type":"match","id":"../bad"}]}}}}`)
	idsPath := writeFixtureFile(t, tmp, "midstream.txt", "m1\nm2\nm3\nbad/id\n")

	for _, tc := range []struct {
		name  string
		flag  string
		input string
	}{
		{"samples_midstream", "--input", samplesPath},
		{"ids_midstream", "--ids", idsPath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := runCollector(t, tmp, nil,
				"discover", "--shard", "steam", tc.flag, tc.input, "--data-dir", dataDir, "--run-id", tc.name,
			)
			if res.ExitCode == 0 {
				t.Fatalf("expected nonzero exit for %s, got 0", tc.name)
			}
			assertNoSnapshotPublished(t, dataDir, tc.name)
		})
	}
}

// AT-16: AC3 — Existing run_id cannot be overwritten (both non-empty and empty snapshots) and original bytes stay unchanged.
func TestAC3_ExistingRunIDCannotBeOverwritten(t *testing.T) {
	t.Run("non_empty_snapshot", func(t *testing.T) {
		tmp := t.TempDir()
		dataDir := filepath.Join(tmp, "data")
		firstInput := writeFixtureFile(t, tmp, "first.json",
			`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","id":"m2"}]}}}}`)
		secondInput := writeFixtureFile(t, tmp, "second.json",
			`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m3"},{"type":"match","id":"m4"}]}}}}`)
		secondIDs := writeFixtureFile(t, tmp, "second.txt", "m5\nm6\n")

		res1 := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--input", firstInput, "--data-dir", dataDir, "--run-id", "demo",
		)
		if res1.ExitCode != 0 {
			t.Fatalf("initial run failed: exit=%d stderr=%q", res1.ExitCode, res1.Stderr)
		}

		snapshotPath := filepath.Join(dataDir, "runs", "demo", "ids.jsonl")
		originalBytes, err := os.ReadFile(snapshotPath)
		if err != nil {
			t.Fatalf("read original snapshot: %v", err)
		}

		// Retry with --input
		res2 := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--input", secondInput, "--data-dir", dataDir, "--run-id", "demo",
		)
		if res2.ExitCode == 0 {
			t.Errorf("expected nonzero exit when overwriting existing run_id via --input, got 0")
		}
		afterBytes, err := os.ReadFile(snapshotPath)
		if err != nil {
			t.Fatalf("read snapshot after overwrite attempt: %v", err)
		}
		if !bytes.Equal(originalBytes, afterBytes) {
			t.Errorf("snapshot contents changed after rejected --input overwrite!\nbefore=%q\nafter=%q", string(originalBytes), string(afterBytes))
		}

		// Retry with --ids
		res3 := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", secondIDs, "--data-dir", dataDir, "--run-id", "demo",
		)
		if res3.ExitCode == 0 {
			t.Errorf("expected nonzero exit when overwriting existing run_id via --ids, got 0")
		}
		afterBytes2, err := os.ReadFile(snapshotPath)
		if err != nil {
			t.Fatalf("read snapshot after second overwrite attempt: %v", err)
		}
		if !bytes.Equal(originalBytes, afterBytes2) {
			t.Errorf("snapshot contents changed after rejected --ids overwrite!\nbefore=%q\nafter=%q", string(originalBytes), string(afterBytes2))
		}
	})

	t.Run("empty_snapshot_cannot_be_overwritten", func(t *testing.T) {
		tmp := t.TempDir()
		dataDir := filepath.Join(tmp, "data")
		emptyIDs := writeFixtureFile(t, tmp, "empty.txt", "")
		nonEmptyIDs := writeFixtureFile(t, tmp, "nonempty.txt", "m1\n")

		res1 := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", emptyIDs, "--data-dir", dataDir, "--run-id", "demo-empty",
		)
		if res1.ExitCode != 0 {
			t.Fatalf("initial empty run failed: exit=%d stderr=%q", res1.ExitCode, res1.Stderr)
		}

		res2 := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", nonEmptyIDs, "--data-dir", dataDir, "--run-id", "demo-empty",
		)
		if res2.ExitCode == 0 {
			t.Errorf("expected nonzero exit when overwriting existing empty snapshot run_id, got 0")
		}

		snapshotPath := filepath.Join(dataDir, "runs", "demo-empty", "ids.jsonl")
		afterBytes, err := os.ReadFile(snapshotPath)
		if err != nil {
			t.Fatalf("read empty snapshot after overwrite attempt: %v", err)
		}
		if len(afterBytes) != 0 {
			t.Errorf("empty snapshot was modified: got %d bytes (%q)", len(afterBytes), string(afterBytes))
		}
	})
}

// AT-17: AC3 — Offline execution requires neither external network nor API key.
func TestAC3_OfflineNoNetworkNoAPIKey(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	samplesPath := writeFixtureFile(t, tmp, "samples.json",
		`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","id":"m2"}]}}}}`)

	brokenProxyEnv := []string{
		"HTTP_PROXY=http://127.0.0.1:1",
		"HTTPS_PROXY=http://127.0.0.1:1",
		"ALL_PROXY=http://127.0.0.1:1",
		"NO_PROXY=",
	}

	before := time.Now().UTC()
	res := runCollector(t, tmp, brokenProxyEnv,
		"discover", "--shard", "steam", "--input", samplesPath, "--data-dir", dataDir, "--run-id", "offline-check",
	)
	after := time.Now().UTC()

	if res.ExitCode != 0 {
		t.Fatalf("expected offline run to succeed without API key or network, got exit=%d stderr=%q", res.ExitCode, res.Stderr)
	}
	records := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", "offline-check", "ids.jsonl"), before, after)
	if len(records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(records))
	}
}

// AT-18: AC3 — Git ignores data/, .env, and temporary files, and none are tracked.
func TestAC3_GitIgnoreLocalDataAndSecrets(t *testing.T) {
	ignoredPaths := []string{
		"data/",
		"data/runs/demo/ids.jsonl",
		".env",
		"scratch.tmp",
	}

	for _, p := range ignoredPaths {
		cmd := exec.Command("git", "check-ignore", "-q", p)
		cmd.Dir = repoRoot
		if err := cmd.Run(); err != nil {
			t.Errorf("expected path %q to be ignored by git (.gitignore), but git check-ignore failed: %v", p, err)
		}
	}

	trackedCmd := exec.Command("git", "ls-files", "data", ".env")
	trackedCmd.Dir = repoRoot
	out, err := trackedCmd.Output()
	if err != nil {
		t.Fatalf("git ls-files failed: %v", err)
	}
	if strings.TrimSpace(string(out)) != "" {
		t.Errorf("sensitive or local data paths are tracked in git: %q", strings.TrimSpace(string(out)))
	}
}

// AT-19 (Independent EC5 / Q1): Same match ID across different shards produces independent snapshots.
func TestIndependent_CrossShardSameMatchID(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	idsPath := writeFixtureFile(t, tmp, "shared.txt", "m1\nm1\n")

	for _, tc := range []struct {
		shard string
		runID string
	}{
		{"steam", "run-steam"},
		{"kakao", "run-kakao"},
	} {
		before := time.Now().UTC()
		res := runCollector(t, tmp, nil,
			"discover", "--shard", tc.shard, "--ids", idsPath, "--data-dir", dataDir, "--run-id", tc.runID,
		)
		after := time.Now().UTC()
		if res.ExitCode != 0 {
			t.Fatalf("shard=%s failed: exit=%d stderr=%q", tc.shard, res.ExitCode, res.Stderr)
		}
		records := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", tc.runID, "ids.jsonl"), before, after)
		if len(records) != 1 || records[0].MatchID != "m1" || records[0].Shard != tc.shard {
			t.Errorf("shard=%s unexpected records: %+v", tc.shard, records)
		}
	}
}

// AT-20 (Independent EC): Boundary ASCII allowed characters [A-Za-z0-9_-] including UUIDs.
func TestIndependent_ValidASCIIBoundaryCharsAndUUIDs(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	validIDs := []string{
		"A",
		"z",
		"0",
		"-",
		"_",
		"Match_01-AZ_9z",
		"550e8400-e29b-41d4-a716-446655440000",
	}

	idsPath := writeFixtureFile(t, tmp, "valid_boundary.txt", strings.Join(validIDs, "\n")+"\n")
	before := time.Now().UTC()
	res := runCollector(t, tmp, nil,
		"discover", "--shard", "PC_Steam-01", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "Run_01-AZ_9z",
	)
	after := time.Now().UTC()
	if res.ExitCode != 0 {
		t.Fatalf("expected valid ASCII boundary chars to succeed, got exit=%d stderr=%q", res.ExitCode, res.Stderr)
	}
	records := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", "Run_01-AZ_9z", "ids.jsonl"), before, after)
	if len(records) != len(validIDs) {
		t.Fatalf("got %d records, want %d", len(records), len(validIDs))
	}
	for i, want := range validIDs {
		if records[i].MatchID != want {
			t.Errorf("record[%d].match_id = %q, want %q", i, records[i].MatchID, want)
		}
		if records[i].Shard != "PC_Steam-01" {
			t.Errorf("record[%d].shard = %q, want %q", i, records[i].Shard, "PC_Steam-01")
		}
	}
}

// AT-21 (Independent EC): Realistic PUBG Samples payload with extra JSON:API fields (attributes, links, meta).
func TestIndependent_RealisticSamplesWithExtraFields(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	realistic := `{
		"data": {
			"type": "sample",
			"id": "sample-2026-12-25",
			"attributes": {
				"createdAt": "2026-12-25T00:00:00Z",
				"titleId": "bluehole-pubg",
				"shardId": "steam"
			},
			"relationships": {
				"matches": {
					"data": [
						{"type": "match", "id": "550e8400-e29b-41d4-a716-446655440001"},
						{"type": "match", "id": "550e8400-e29b-41d4-a716-446655440002"},
						{"type": "match", "id": "550e8400-e29b-41d4-a716-446655440001"}
					]
				}
			}
		},
		"links": {
			"self": "https://example.invalid/shards/steam/samples"
		},
		"meta": {}
	}`
	samplesPath := writeFixtureFile(t, tmp, "realistic_samples.json", realistic)

	before := time.Now().UTC()
	res := runCollector(t, tmp, nil,
		"discover", "--shard", "steam", "--input", samplesPath, "--data-dir", dataDir, "--run-id", "realistic-sample",
	)
	after := time.Now().UTC()
	if res.ExitCode != 0 {
		t.Fatalf("expected realistic Samples JSON to succeed, got exit=%d stderr=%q", res.ExitCode, res.Stderr)
	}
	records := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", "realistic-sample", "ids.jsonl"), before, after)
	want := []string{
		"550e8400-e29b-41d4-a716-446655440001",
		"550e8400-e29b-41d4-a716-446655440002",
	}
	if len(records) != len(want) {
		t.Fatalf("got %d records, want %d", len(records), len(want))
	}
	for i, w := range want {
		if records[i].MatchID != w {
			t.Errorf("record[%d].match_id = %q, want %q", i, records[i].MatchID, w)
		}
	}
}

// AT-25 (Independent EC): Concurrent CLI processes targeting the same run_id must have exactly one winner and zero corruption.
func TestIndependent_ConcurrentCLIProcessesSameRunID(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")

	const workers = 4
	inputs := make([]string, workers)
	for i := 0; i < workers; i++ {
		content := fmt.Sprintf("worker%d_m1\nworker%d_m2\n", i, i)
		inputs[i] = writeFixtureFile(t, tmp, fmt.Sprintf("w%d.txt", i), content)
	}

	before := time.Now().UTC()
	var wg sync.WaitGroup
	results := make([]cmdResult, workers)
	start := make(chan struct{})

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx] = runCollector(t, tmp, nil,
				"discover", "--shard", "steam", "--ids", inputs[idx], "--data-dir", dataDir, "--run-id", "race-demo",
			)
		}(i)
	}
	close(start)
	wg.Wait()
	after := time.Now().UTC()

	winners := 0
	winnerIdx := -1
	for i, r := range results {
		if r.ExitCode == 0 {
			winners++
			winnerIdx = i
		}
	}
	if winners != 1 {
		t.Fatalf("expected exactly 1 winning process out of %d, got %d; results=%+v", workers, winners, results)
	}

	snapshotPath := filepath.Join(dataDir, "runs", "race-demo", "ids.jsonl")
	records := parseAndValidateJSONL(t, snapshotPath, before, after)
	want1 := fmt.Sprintf("worker%d_m1", winnerIdx)
	want2 := fmt.Sprintf("worker%d_m2", winnerIdx)
	if len(records) != 2 || records[0].MatchID != want1 || records[1].MatchID != want2 {
		t.Errorf("snapshot does not match winner %d: got %+v, want [%s, %s]", winnerIdx, records, want1, want2)
	}

	// Ensure no leftover .tmp-* entries remain in data/runs.
	entries, err := os.ReadDir(filepath.Join(dataDir, "runs"))
	if err != nil {
		t.Fatalf("readdir runs: %v", err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), ".tmp") {
			t.Errorf("leftover temp entry after concurrent runs: %q", e.Name())
		}
	}
}

// AT-26 (Independent EC): Directory passed as input file, or existing regular file passed as --data-dir.
func TestIndependent_FilesystemTypeMismatches(t *testing.T) {
	t.Run("input_is_directory", func(t *testing.T) {
		tmp := t.TempDir()
		dirInput := filepath.Join(tmp, "not_a_file")
		if err := os.MkdirAll(dirInput, 0o755); err != nil {
			t.Fatal(err)
		}
		dataDir := filepath.Join(tmp, "data")
		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--input", dirInput, "--data-dir", dataDir, "--run-id", "dir-input",
		)
		if res.ExitCode == 0 {
			t.Errorf("expected nonzero exit when --input is a directory, got 0")
		}
		assertNoSnapshotPublished(t, dataDir, "dir-input")
	})

	t.Run("ids_is_directory", func(t *testing.T) {
		tmp := t.TempDir()
		dirInput := filepath.Join(tmp, "not_a_file")
		if err := os.MkdirAll(dirInput, 0o755); err != nil {
			t.Fatal(err)
		}
		dataDir := filepath.Join(tmp, "data")
		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", dirInput, "--data-dir", dataDir, "--run-id", "dir-ids",
		)
		if res.ExitCode == 0 {
			t.Errorf("expected nonzero exit when --ids is a directory, got 0")
		}
		assertNoSnapshotPublished(t, dataDir, "dir-ids")
	})

	t.Run("data_dir_is_regular_file", func(t *testing.T) {
		tmp := t.TempDir()
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")
		fileAsDataDir := writeFixtureFile(t, tmp, "data_file", "keep-me-intact")

		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", fileAsDataDir, "--run-id", "file-datadir",
		)
		if res.ExitCode == 0 {
			t.Errorf("expected nonzero exit when --data-dir is a regular file, got 0")
		}
		got, err := os.ReadFile(fileAsDataDir)
		if err != nil {
			t.Fatalf("read original file: %v", err)
		}
		if string(got) != "keep-me-intact" {
			t.Errorf("existing file at --data-dir was altered: got %q", string(got))
		}
	})
}

// AT-27 (Independent EC): Leading/trailing whitespace in --shard or --run-id is rejected as unsafe.
func TestIndependent_WhitespacePaddedShardAndRunIDRejected(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

	res1 := runCollector(t, tmp, nil,
		"discover", "--shard", " steam ", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "padded-shard",
	)
	if res1.ExitCode == 0 {
		t.Errorf("expected nonzero exit for padded --shard, got 0")
	}
	assertNoSnapshotPublished(t, dataDir, "padded-shard")

	res2 := runCollector(t, tmp, nil,
		"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", " padded-run ",
	)
	if res2.ExitCode == 0 {
		t.Errorf("expected nonzero exit for padded --run-id, got 0")
	}
	assertNoSnapshotPublished(t, dataDir, " padded-run ")
}

