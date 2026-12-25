package acceptance

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Exploratory tests observe and log boundary/underspecified behaviors separately
// from mandatory AC pass/fail checks. They still assert basic safety invariants
// (no crashes, no corrupt JSONL if exit==0).

// AT-22 (Exploratory): Default --data-dir behavior when flag is omitted.
func TestExploratory_DefaultDataDir(t *testing.T) {
	tmp := t.TempDir()
	idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

	before := time.Now().UTC()
	res := runCollector(t, tmp, nil,
		"discover", "--shard", "steam", "--ids", idsPath, "--run-id", "default-dir-test",
	)
	after := time.Now().UTC()

	t.Logf("[EXPLORATORY default --data-dir] exit=%d stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
	if res.ExitCode == 0 {
		defaultPath := filepath.Join(tmp, "data", "runs", "default-dir-test", "ids.jsonl")
		if _, err := os.Stat(defaultPath); err != nil {
			t.Errorf("exit=0 without --data-dir, but default path %s was not created: %v", defaultPath, err)
		} else {
			recs := parseAndValidateJSONL(t, defaultPath, before, after)
			t.Logf("[EXPLORATORY default --data-dir] created %s with %d record(s)", defaultPath, len(recs))
		}
	}
}

// AT-23a (Exploratory): Whitespace-padded match ID inside Samples JSON ("  m1  ").
func TestExploratory_SamplesWhitespacePaddedID(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	samplesPath := writeFixtureFile(t, tmp, "padded.json",
		`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"  m1  "},{"type":"match","id":"m1"}]}}}}`)

	before := time.Now().UTC()
	res := runCollector(t, tmp, nil,
		"discover", "--shard", "steam", "--input", samplesPath, "--data-dir", dataDir, "--run-id", "exp-padded",
	)
	after := time.Now().UTC()

	t.Logf("[EXPLORATORY samples padded ID] exit=%d stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
	if res.ExitCode == 0 {
		recs := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", "exp-padded", "ids.jsonl"), before, after)
		t.Logf("[EXPLORATORY samples padded ID] emitted %d record(s): %+v", len(recs), recs)
		for _, r := range recs {
			if strings.TrimSpace(r.MatchID) != r.MatchID {
				t.Errorf("emitted untrimmed unsafe match_id %q into JSONL", r.MatchID)
			}
		}
	} else {
		assertNoSnapshotPublished(t, dataDir, "exp-padded")
	}
}

// AT-23b (Exploratory): Non-match relationship item type ("type": "asset") inside matches.data.
func TestExploratory_SamplesNonMatchType(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	samplesPath := writeFixtureFile(t, tmp, "nonmatch.json",
		`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"asset","id":"a1"},{"type":"match","id":"m1"}]}}}}`)

	before := time.Now().UTC()
	res := runCollector(t, tmp, nil,
		"discover", "--shard", "steam", "--input", samplesPath, "--data-dir", dataDir, "--run-id", "exp-nonmatch",
	)
	after := time.Now().UTC()

	t.Logf("[EXPLORATORY samples non-match type] exit=%d stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
	if res.ExitCode == 0 {
		recs := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", "exp-nonmatch", "ids.jsonl"), before, after)
		t.Logf("[EXPLORATORY samples non-match type] emitted %d record(s): %+v", len(recs), recs)
	} else {
		assertNoSnapshotPublished(t, dataDir, "exp-nonmatch")
	}
}

// AT-23c (Exploratory): UTF-8 BOM prefix on first line of IDs file.
func TestExploratory_IDsFileUTF8BOM(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	idsPath := writeFixtureFile(t, tmp, "bom_ids.txt", "\xef\xbb\xbfm1\nm2\n")

	before := time.Now().UTC()
	res := runCollector(t, tmp, nil,
		"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "exp-bom",
	)
	after := time.Now().UTC()

	t.Logf("[EXPLORATORY IDs UTF-8 BOM] exit=%d stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
	if res.ExitCode == 0 {
		recs := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", "exp-bom", "ids.jsonl"), before, after)
		t.Logf("[EXPLORATORY IDs UTF-8 BOM] emitted %d record(s): %+v", len(recs), recs)
		for _, r := range recs {
			if strings.HasPrefix(r.MatchID, "\xef\xbb\xbf") {
				t.Errorf("UTF-8 BOM leaked into match_id %q", r.MatchID)
			}
		}
	} else {
		assertNoSnapshotPublished(t, dataDir, "exp-bom")
	}
}

// AT-23d (Exploratory): Pre-existing empty runs/{run_id} directory (without ids.jsonl).
func TestExploratory_PreExistingEmptyRunDir(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	runDir := filepath.Join(dataDir, "runs", "preexisting")
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		t.Fatalf("mkdir preexisting: %v", err)
	}
	idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

	res := runCollector(t, tmp, nil,
		"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "preexisting",
	)
	t.Logf("[EXPLORATORY pre-existing empty run dir] exit=%d stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
}

// AT-23e (Exploratory): Large input (2,000 unique IDs + 2,000 duplicates) preserves exact first-occurrence order.
func TestExploratory_LargeInputOrderingStability(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	const n = 2000
	var b strings.Builder
	want := make([]string, 0, n)
	for i := n; i >= 1; i-- {
		id := fmt.Sprintf("match_%05d", i)
		want = append(want, id)
		b.WriteString(id)
		b.WriteByte('\n')
	}
	// Append duplicates in opposite order
	for i := 1; i <= n; i++ {
		b.WriteString(fmt.Sprintf("match_%05d\n", i))
	}
	idsPath := writeFixtureFile(t, tmp, "large_ids.txt", b.String())

	before := time.Now().UTC()
	res := runCollector(t, tmp, nil,
		"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "exp-large",
	)
	after := time.Now().UTC()

	if res.ExitCode != 0 {
		t.Fatalf("expected large input exit 0, got %d; stderr=%q", res.ExitCode, res.Stderr)
	}
	recs := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", "exp-large", "ids.jsonl"), before, after)
	if len(recs) != n {
		t.Fatalf("got %d records, want %d", len(recs), n)
	}
	for i, w := range want {
		if recs[i].MatchID != w {
			t.Fatalf("first mismatch at index %d: got %q, want %q", i, recs[i].MatchID, w)
		}
	}
	t.Logf("[EXPLORATORY large input] verified %d unique IDs (from %d lines) in exact reverse first-occurrence order", n, 2*n)
}

// AT-23f (Exploratory): Line exceeding bufio.Scanner's default 64 KiB token limit (70 KiB leading spaces + valid ID).
func TestExploratory_VeryLongWhitespaceLineInIDsFile(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	longLine := strings.Repeat(" ", 70*1024) + "m1\n"
	idsPath := writeFixtureFile(t, tmp, "long_line.txt", longLine)

	before := time.Now().UTC()
	res := runCollector(t, tmp, nil,
		"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "exp-longline",
	)
	after := time.Now().UTC()

	t.Logf("[EXPLORATORY 70KiB line in IDs file] exit=%d stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
	if res.ExitCode == 0 {
		recs := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", "exp-longline", "ids.jsonl"), before, after)
		t.Logf("[EXPLORATORY 70KiB line in IDs file] emitted %d record(s)", len(recs))
	} else {
		assertNoSnapshotPublished(t, dataDir, "exp-longline")
	}
}

// AT-23g (Exploratory): Unexpected data.type ("not_sample") and null item inside matches.data.
func TestExploratory_SamplesUnexpectedDataTypeAndNullItem(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{
			name:    "data_type_not_sample",
			content: `{"data":{"type":"not_sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}}}`,
		},
		{
			name:    "null_item_in_matches_data",
			content: `{"data":{"type":"sample","relationships":{"matches":{"data":[null]}}}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			dataDir := filepath.Join(tmp, "data")
			samplesPath := writeFixtureFile(t, tmp, tc.name+".json", tc.content)

			res := runCollector(t, tmp, nil,
				"discover", "--shard", "steam", "--input", samplesPath, "--data-dir", dataDir, "--run-id", "exp-"+tc.name,
			)
			t.Logf("[EXPLORATORY %s] exit=%d stdout=%q stderr=%q", tc.name, res.ExitCode, res.Stdout, res.Stderr)
			if res.ExitCode != 0 {
				assertNoSnapshotPublished(t, dataDir, "exp-"+tc.name)
			}
		})
	}
}

// AT-23h (Exploratory): Verify documented exit codes on compiled binary (0 success, 1 runtime/data/overwrite, 2 CLI usage).
func TestExploratory_DocumentedExitCodes(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

	rSuccess := runCollector(t, tmp, nil, "discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "exit-ok")
	rOverwrite := runCollector(t, tmp, nil, "discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "exit-ok")
	rUsage := runCollector(t, tmp, nil, "discover", "--shard", "steam", "--input", idsPath, "--ids", idsPath, "--data-dir", dataDir, "--run-id", "exit-usage")

	t.Logf("[EXPLORATORY exit codes] success=%d (doc: 0), overwrite=%d (doc: 1), mutually_exclusive_flags=%d (doc: 2)",
		rSuccess.ExitCode, rOverwrite.ExitCode, rUsage.ExitCode)
}

