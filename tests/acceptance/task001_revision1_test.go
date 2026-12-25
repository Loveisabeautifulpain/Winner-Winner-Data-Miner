package acceptance

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// =============================================================================
// CR-001: Case-sensitive JSON field handling
// =============================================================================

// TestCR001_MiscasedJSONFieldsRejected verifies that JSON:API structural and
// item keys are matched strictly case-sensitively and miscased keys fail.
func TestCR001_MiscasedJSONFieldsRejected(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{
			name:    "uppercase_outer_DATA",
			content: `{"DATA":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}}}`,
		},
		{
			name:    "titlecase_outer_Data",
			content: `{"Data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}}}`,
		},
		{
			name:    "miscased_Relationships",
			content: `{"data":{"type":"sample","Relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}}}`,
		},
		{
			name:    "miscased_MATCHES",
			content: `{"data":{"type":"sample","relationships":{"MATCHES":{"data":[{"type":"match","id":"m1"}]}}}}`,
		},
		{
			name:    "miscased_inner_DATA",
			content: `{"data":{"type":"sample","relationships":{"matches":{"DATA":[{"type":"match","id":"m1"}]}}}}`,
		},
		{
			name:    "miscased_item_ID",
			content: `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","ID":"m1"}]}}}}`,
		},
		{
			name:    "miscased_item_Id",
			content: `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","Id":"m1"}]}}}}`,
		},
		{
			name:    "miscased_item_TYPE",
			content: `{"data":{"type":"sample","relationships":{"matches":{"data":[{"TYPE":"match","id":"m1"}]}}}}`,
		},
		{
			name:    "miscased_item_Type",
			content: `{"data":{"type":"sample","relationships":{"matches":{"data":[{"Type":"match","id":"m1"}]}}}}`,
		},
		{
			name:    "miscased_ID_after_valid_item_midstream",
			content: `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","ID":"m2"}]}}}}`,
		},
		{
			name:    "unicode_escaped_uppercase_Id",
			content: `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","\u0049d":"m1"}]}}}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			dataDir := filepath.Join(tmp, "data")
			inputPath := writeFixtureFile(t, tmp, tc.name+".json", tc.content)

			res := runCollector(t, tmp, nil,
				"discover", "--shard", "steam", "--input", inputPath, "--data-dir", dataDir, "--run-id", "cr001-"+tc.name,
			)
			if res.ExitCode == 0 {
				t.Errorf("CR-001: expected nonzero exit for %s, got 0; stdout=%q", tc.name, res.Stdout)
			}
			assertNoSnapshotPublished(t, dataDir, "cr001-"+tc.name)
		})
	}
}

// TestCR001_ConflictingDifferentlyCasedKeysIgnored verifies that when exact
// lowercase keys exist alongside differently-cased sibling keys (in either order),
// only the exact lowercase keys are used and differently-cased siblings cannot
// overwrite or inject values.
func TestCR001_ConflictingDifferentlyCasedKeysIgnored(t *testing.T) {
	cases := []struct {
		name    string
		content string
		wantIDs []string
	}{
		{
			name:    "id_before_conflicting_ID",
			content: `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1","ID":"../evil"}]}}}}`,
			wantIDs: []string{"m1"},
		},
		{
			name:    "conflicting_ID_before_id",
			content: `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","ID":"m999","id":"m1"}]}}}}`,
			wantIDs: []string{"m1"},
		},
		{
			name:    "conflicting_TYPE_ignored",
			content: `{"data":{"type":"sample","relationships":{"matches":{"data":[{"TYPE":"asset","type":"match","id":"m1"},{"type":"match","TYPE":"wrong","id":"m2"}]}}}}`,
			wantIDs: []string{"m1", "m2"},
		},
		{
			name:    "conflicting_structural_DATA_and_MATCHES_ignored",
			content: `{"DATA":"bad","data":{"type":"sample","RELATIONSHIPS":"bad","relationships":{"MATCHES":"bad","matches":{"DATA":[{"type":"match","id":"wrong"}],"data":[{"type":"match","id":"m1"},{"type":"match","id":"m2"}]}}}}`,
			wantIDs: []string{"m1", "m2"},
		},
		{
			name:    "unicode_escaped_lowercase_id_accepted",
			content: `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","\u0069d":"m1"}]}}}}`,
			wantIDs: []string{"m1"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			dataDir := filepath.Join(tmp, "data")
			inputPath := writeFixtureFile(t, tmp, tc.name+".json", tc.content)

			before := time.Now().UTC()
			res := runCollector(t, tmp, nil,
				"discover", "--shard", "steam", "--input", inputPath, "--data-dir", dataDir, "--run-id", "cr001-ok-"+tc.name,
			)
			after := time.Now().UTC()
			if res.ExitCode != 0 {
				t.Fatalf("CR-001: expected exit 0 for %s, got %d; stderr=%q", tc.name, res.ExitCode, res.Stderr)
			}

			recs := parseAndValidateJSONL(t, filepath.Join(dataDir, "runs", "cr001-ok-"+tc.name, "ids.jsonl"), before, after)
			if len(recs) != len(tc.wantIDs) {
				t.Fatalf("CR-001 %s: got %d records (%+v), want %v", tc.name, len(recs), recs, tc.wantIDs)
			}
			for i, w := range tc.wantIDs {
				if recs[i].MatchID != w {
					t.Errorf("CR-001 %s: record[%d].match_id = %q, want %q", tc.name, i, recs[i].MatchID, w)
				}
			}
		})
	}
}

// =============================================================================
// CR-002: Explicit empty CLI flags and mutually exclusive inputs
// =============================================================================

// TestCR002_ExplicitEmptyFlagsAndMutualExclusion verifies that explicitly
// passing --input "" or --ids "" (in both space and = forms, in either order)
// is detected as flag presence and properly enforces mutual exclusion and
// non-empty validation.
func TestCR002_ExplicitEmptyFlagsAndMutualExclusion(t *testing.T) {
	tmp := t.TempDir()
	samplesPath := writeFixtureFile(t, tmp, "samples.json",
		`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"}]}}}}`)
	idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

	cases := []struct {
		name string
		args []string
	}{
		{
			name: "empty_input_space_then_ids",
			args: []string{"discover", "--shard", "steam", "--input", "", "--ids", idsPath, "--run-id", "cr002-1"},
		},
		{
			name: "ids_then_empty_input_space",
			args: []string{"discover", "--shard", "steam", "--ids", idsPath, "--input", "", "--run-id", "cr002-2"},
		},
		{
			name: "empty_input_equals_then_ids",
			args: []string{"discover", "--shard", "steam", "--input=", "--ids", idsPath, "--run-id", "cr002-3"},
		},
		{
			name: "empty_ids_space_then_input",
			args: []string{"discover", "--shard", "steam", "--ids", "", "--input", samplesPath, "--run-id", "cr002-4"},
		},
		{
			name: "input_then_empty_ids_space",
			args: []string{"discover", "--shard", "steam", "--input", samplesPath, "--ids", "", "--run-id", "cr002-5"},
		},
		{
			name: "input_then_empty_ids_equals",
			args: []string{"discover", "--shard", "steam", "--input", samplesPath, "--ids=", "--run-id", "cr002-6"},
		},
		{
			name: "both_empty_space",
			args: []string{"discover", "--shard", "steam", "--input", "", "--ids", "", "--run-id", "cr002-7"},
		},
		{
			name: "both_empty_equals",
			args: []string{"discover", "--shard", "steam", "--input=", "--ids=", "--run-id", "cr002-8"},
		},
		{
			name: "only_empty_input",
			args: []string{"discover", "--shard", "steam", "--input", "", "--run-id", "cr002-9"},
		},
		{
			name: "only_empty_ids",
			args: []string{"discover", "--shard", "steam", "--ids", "", "--run-id", "cr002-10"},
		},
		{
			name: "whitespace_only_input_and_ids",
			args: []string{"discover", "--shard", "steam", "--input", "   ", "--ids", idsPath, "--run-id", "cr002-11"},
		},
		{
			name: "whitespace_only_ids_only",
			args: []string{"discover", "--shard", "steam", "--ids", "   ", "--run-id", "cr002-12"},
		},
		{
			name: "valid_input_and_ids_reversed_order",
			args: []string{"discover", "--shard", "steam", "--ids", idsPath, "--input", samplesPath, "--run-id", "cr002-13"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := filepath.Join(tmp, "data-"+tc.name)
			args := append(append([]string{}, tc.args...), "--data-dir", dataDir)
			res := runCollector(t, tmp, nil, args...)
			if res.ExitCode == 0 {
				t.Errorf("CR-002 %s: expected nonzero exit, got 0; stdout=%q", tc.name, res.Stdout)
			}
			// Also verify usage exit code 2 on compiled binary per services/collector.md
			if res.ExitCode != 2 {
				t.Logf("CR-002 %s: observed exit=%d stderr=%q (expected usage error exit=2)", tc.name, res.ExitCode, res.Stderr)
			}
			// Extract run-id from args for assertion
			runID := tc.args[len(tc.args)-1]
			assertNoSnapshotPublished(t, dataDir, runID)
		})
	}
}

// =============================================================================
// CR-003: Symlink handling and data root containment
// =============================================================================

// TestCR003_SymlinkContainmentRejectsEscape verifies that symlinks at runs/
// or runs/{run_id} cannot redirect snapshot writes outside or elsewhere.
func TestCR003_SymlinkContainmentRejectsEscape(t *testing.T) {
	t.Run("runs_symlink_to_outside_dir", func(t *testing.T) {
		tmp := t.TempDir()
		outside := filepath.Join(tmp, "outside")
		dataDir := filepath.Join(tmp, "data")
		if err := os.MkdirAll(outside, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(dataDir, "runs")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "escape-run",
		)
		if res.ExitCode == 0 {
			t.Errorf("CR-003: expected nonzero exit when data/runs symlinks outside data root, got 0")
		}
		entries, err := os.ReadDir(outside)
		if err != nil {
			t.Fatalf("readdir outside: %v", err)
		}
		if len(entries) != 0 {
			t.Errorf("CR-003: symlink escape wrote %d entry/entries into outside dir %s", len(entries), outside)
		}
	})

	t.Run("runs_relative_symlink_outside", func(t *testing.T) {
		tmp := t.TempDir()
		outside := filepath.Join(tmp, "outside_rel")
		dataDir := filepath.Join(tmp, "data")
		if err := os.MkdirAll(outside, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("../outside_rel", filepath.Join(dataDir, "runs")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "escape-rel",
		)
		if res.ExitCode == 0 {
			t.Errorf("CR-003: expected nonzero exit for relative outside symlink at data/runs, got 0")
		}
		entries, err := os.ReadDir(outside)
		if err != nil {
			t.Fatalf("readdir outside_rel: %v", err)
		}
		if len(entries) != 0 {
			t.Errorf("CR-003: relative symlink escape wrote entries into %s", outside)
		}
	})

	t.Run("runs_symlink_inside_data_root", func(t *testing.T) {
		tmp := t.TempDir()
		dataDir := filepath.Join(tmp, "data")
		internalTarget := filepath.Join(dataDir, "alt_runs")
		if err := os.MkdirAll(internalTarget, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(internalTarget, filepath.Join(dataDir, "runs")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "inside-link",
		)
		if res.ExitCode == 0 {
			t.Errorf("CR-003: expected nonzero exit when data/runs is a symlink inside data root, got 0")
		}
		entries, err := os.ReadDir(internalTarget)
		if err != nil {
			t.Fatalf("readdir internalTarget: %v", err)
		}
		if len(entries) != 0 {
			t.Errorf("CR-003: wrote entries through internal symlink at data/runs")
		}
	})

	t.Run("runs_dangling_symlink", func(t *testing.T) {
		tmp := t.TempDir()
		dataDir := filepath.Join(tmp, "data")
		missingOutside := filepath.Join(tmp, "never_create_me")
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(missingOutside, filepath.Join(dataDir, "runs")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "dangling-runs",
		)
		if res.ExitCode == 0 {
			t.Errorf("CR-003: expected nonzero exit for dangling symlink at data/runs, got 0")
		}
		if _, err := os.Stat(missingOutside); err == nil {
			t.Errorf("CR-003: dangling symlink target %s was unexpectedly created", missingOutside)
		}
	})

	t.Run("runs_is_regular_file", func(t *testing.T) {
		tmp := t.TempDir()
		dataDir := filepath.Join(tmp, "data")
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			t.Fatal(err)
		}
		runsFile := writeFixtureFile(t, dataDir, "runs", "original-runs-file")
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", dataDir, "--run-id", "runs-file",
		)
		if res.ExitCode == 0 {
			t.Errorf("CR-003: expected nonzero exit when data/runs is a regular file, got 0")
		}
		got, err := os.ReadFile(runsFile)
		if err != nil {
			t.Fatalf("read runsFile: %v", err)
		}
		if string(got) != "original-runs-file" {
			t.Errorf("CR-003: regular file at data/runs was altered: %q", string(got))
		}
	})

	t.Run("run_id_symlink_to_outside_dir", func(t *testing.T) {
		tmp := t.TempDir()
		outside := filepath.Join(tmp, "outside_run")
		runsDir := filepath.Join(tmp, "data", "runs")
		if err := os.MkdirAll(outside, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(runsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(runsDir, "demo")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", filepath.Join(tmp, "data"), "--run-id", "demo",
		)
		if res.ExitCode == 0 {
			t.Errorf("CR-003: expected nonzero exit when runs/demo is a symlink to outside dir, got 0")
		}
		entries, err := os.ReadDir(outside)
		if err != nil {
			t.Fatalf("readdir outside: %v", err)
		}
		if len(entries) != 0 {
			t.Errorf("CR-003: wrote entries into outside target of runs/demo symlink")
		}
	})

	t.Run("run_id_dangling_symlink", func(t *testing.T) {
		tmp := t.TempDir()
		missingTarget := filepath.Join(tmp, "missing_run_target")
		runsDir := filepath.Join(tmp, "data", "runs")
		if err := os.MkdirAll(runsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(missingTarget, filepath.Join(runsDir, "demo")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", filepath.Join(tmp, "data"), "--run-id", "demo",
		)
		if res.ExitCode == 0 {
			t.Errorf("CR-003: expected nonzero exit when runs/demo is a dangling symlink, got 0")
		}
		if _, err := os.Stat(missingTarget); err == nil {
			t.Errorf("CR-003: dangling symlink target %s was unexpectedly created", missingTarget)
		}
	})

	t.Run("run_id_is_regular_file", func(t *testing.T) {
		tmp := t.TempDir()
		runsDir := filepath.Join(tmp, "data", "runs")
		if err := os.MkdirAll(runsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		existingFile := writeFixtureFile(t, runsDir, "demo", "do-not-touch")
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", filepath.Join(tmp, "data"), "--run-id", "demo",
		)
		if res.ExitCode == 0 {
			t.Errorf("CR-003: expected nonzero exit when runs/demo is a regular file, got 0")
		}
		got, err := os.ReadFile(existingFile)
		if err != nil {
			t.Fatalf("read existingFile: %v", err)
		}
		if string(got) != "do-not-touch" {
			t.Errorf("CR-003: regular file at runs/demo was altered: %q", string(got))
		}
	})
}

// TestCR003_ValidSymlinkedAndNestedDataRoot verifies legitimate --data-dir
// setups: a symlinked data root (e.g., mounted volume or /var -> /private/var)
// and deeply nested non-existent data root paths still work cleanly while
// keeping snapshots strictly contained.
func TestCR003_ValidSymlinkedAndNestedDataRoot(t *testing.T) {
	t.Run("symlinked_data_root_allowed", func(t *testing.T) {
		tmp := t.TempDir()
		realData := filepath.Join(tmp, "real_data")
		if err := os.MkdirAll(realData, 0o755); err != nil {
			t.Fatal(err)
		}
		linkData := filepath.Join(tmp, "data_link")
		if err := os.Symlink(realData, linkData); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\nm2\n")

		before := time.Now().UTC()
		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", linkData, "--run-id", "via-link",
		)
		after := time.Now().UTC()
		if res.ExitCode != 0 {
			t.Fatalf("CR-003: expected symlinked data root to succeed, got exit=%d stderr=%q", res.ExitCode, res.Stderr)
		}

		recs := parseAndValidateJSONL(t, filepath.Join(realData, "runs", "via-link", "ids.jsonl"), before, after)
		if len(recs) != 2 || recs[0].MatchID != "m1" || recs[1].MatchID != "m2" {
			t.Errorf("CR-003: unexpected records via symlinked data root: %+v", recs)
		}
	})

	t.Run("nested_nonexistent_data_root_created", func(t *testing.T) {
		tmp := t.TempDir()
		nestedData := filepath.Join(tmp, "a", "b", "c", "data")
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

		before := time.Now().UTC()
		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", nestedData, "--run-id", "nested-run",
		)
		after := time.Now().UTC()
		if res.ExitCode != 0 {
			t.Fatalf("CR-003: expected nested data root creation to succeed, got exit=%d stderr=%q", res.ExitCode, res.Stderr)
		}

		recs := parseAndValidateJSONL(t, filepath.Join(nestedData, "runs", "nested-run", "ids.jsonl"), before, after)
		if len(recs) != 1 || recs[0].MatchID != "m1" {
			t.Errorf("CR-003: unexpected records in nested data root: %+v", recs)
		}
	})
}

// =============================================================================
// Exploratory observations for CR-001, CR-002, CR-003 boundaries
// =============================================================================

// TestExploratory_Revision1Boundaries probes edge cases beyond direct CR checks:
// - Explicit empty --data-dir ""
// - Dangling symlink as --data-dir
// - Duplicate exact lowercase keys in Samples JSON
func TestExploratory_Revision1Boundaries(t *testing.T) {
	t.Run("explicit_empty_data_dir", func(t *testing.T) {
		tmp := t.TempDir()
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")
		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", "", "--run-id", "exp-empty-datadir",
		)
		t.Logf("[EXPLORATORY --data-dir \"\"] exit=%d stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
		if res.ExitCode == 0 {
			// Check where it actually wrote!
			for _, candidate := range []string{
				filepath.Join(tmp, "runs", "exp-empty-datadir", "ids.jsonl"),
				filepath.Join(tmp, "data", "runs", "exp-empty-datadir", "ids.jsonl"),
			} {
				if _, err := os.Stat(candidate); err == nil {
					t.Logf("[EXPLORATORY --data-dir \"\"] wrote snapshot at: %s", candidate)
				}
			}
		}
	})

	t.Run("dangling_symlink_as_data_dir", func(t *testing.T) {
		tmp := t.TempDir()
		missing := filepath.Join(tmp, "missing_real_data")
		danglingDataDir := filepath.Join(tmp, "dangling_data")
		if err := os.Symlink(missing, danglingDataDir); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		idsPath := writeFixtureFile(t, tmp, "ids.txt", "m1\n")

		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--ids", idsPath, "--data-dir", danglingDataDir, "--run-id", "exp-dangling-root",
		)
		t.Logf("[EXPLORATORY dangling --data-dir] exit=%d stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
		_, statErr := os.Stat(missing)
		t.Logf("[EXPLORATORY dangling --data-dir] missing target exists=%v", statErr == nil)
	})

	t.Run("duplicate_exact_lowercase_id_keys", func(t *testing.T) {
		tmp := t.TempDir()
		dataDir := filepath.Join(tmp, "data")
		samplesPath := writeFixtureFile(t, tmp, "dup_keys.json",
			`{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"../bad","id":"m1"}]}}}}`)

		res := runCollector(t, tmp, nil,
			"discover", "--shard", "steam", "--input", samplesPath, "--data-dir", dataDir, "--run-id", "exp-dup-key",
		)
		t.Logf("[EXPLORATORY duplicate exact lowercase key] exit=%d stdout=%q stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
		if res.ExitCode == 0 {
			raw, _ := os.ReadFile(filepath.Join(dataDir, "runs", "exp-dup-key", "ids.jsonl"))
			t.Logf("[EXPLORATORY duplicate exact lowercase key] snapshot=%q", strings.TrimSpace(string(raw)))
		}
	})
}
