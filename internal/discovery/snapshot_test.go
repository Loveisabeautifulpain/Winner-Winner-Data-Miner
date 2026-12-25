package discovery

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var oneRecord = []Record{{Shard: "steam", MatchID: "m1", Source: SourceIDsFile}}

func symlink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("platform limitation: cannot create symlinks here: %v", err)
	}
}

func mkdir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatal(err)
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// wantEntries checks the exact names in dir, so stray staging also fails.
func wantEntries(t *testing.T, dir string, want ...string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range entries {
		got = append(got, e.Name())
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("%s holds %q, want %q", dir, got, want)
	}
}

func wantContent(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != want {
		t.Errorf("%s = %q (%v), want %q", path, got, err, want)
	}
}

func wantLink(t *testing.T, link, target string) {
	t.Helper()
	if got, err := os.Readlink(link); err != nil || got != target {
		t.Errorf("link %s -> %q (%v), want %q", link, got, err, target)
	}
}

func TestWriteSnapshotRejectsRunsSymlink(t *testing.T) {
	for _, tt := range []struct {
		name, target string
	}{
		{"relative outside", filepath.Join("..", "outside")},
		{"dangling", filepath.Join("..", "missing")},
		{"inside data root", "other"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			data, outside := filepath.Join(root, "data"), filepath.Join(root, "outside")
			mkdir(t, filepath.Join(data, "other"))
			mkdir(t, outside)
			sentinel := filepath.Join(outside, "sentinel")
			writeFile(t, sentinel, "keep")
			link := filepath.Join(data, "runs")
			symlink(t, tt.target, link)

			_, err := WriteSnapshot(data, "demo", oneRecord)
			if err == nil || !strings.Contains(err.Error(), "symlink") {
				t.Errorf("err = %v, want symlink rejection", err)
			}
			wantLink(t, link, tt.target)
			wantContent(t, sentinel, "keep")
			wantEntries(t, outside, "sentinel")
			wantEntries(t, filepath.Join(data, "other"))
			wantEntries(t, data, "other", "runs")
			wantEntries(t, root, "data", "outside")
		})
	}
}

func TestWriteSnapshotRejectsRunsFile(t *testing.T) {
	data := t.TempDir()
	runs := filepath.Join(data, "runs")
	writeFile(t, runs, "keep")
	if _, err := WriteSnapshot(data, "demo", oneRecord); err == nil || !strings.Contains(err.Error(), "not a directory") {
		t.Errorf("err = %v, want not a directory", err)
	}
	wantContent(t, runs, "keep")
	wantEntries(t, data, "runs")
}

func TestWriteSnapshotRejectsExistingRunSymlink(t *testing.T) {
	for _, name := range []string{"outside", "missing"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			runs, outside := filepath.Join(root, "data", "runs"), filepath.Join(root, "outside")
			mkdir(t, runs)
			mkdir(t, outside)
			sentinel := filepath.Join(outside, "ids.jsonl")
			writeFile(t, sentinel, "keep")
			target := filepath.Join(root, name)
			link := filepath.Join(runs, "demo")
			symlink(t, target, link)

			if _, err := WriteSnapshot(filepath.Join(root, "data"), "demo", oneRecord); !errors.Is(err, ErrRunExists) {
				t.Errorf("err = %v, want ErrRunExists", err)
			}
			wantLink(t, link, target)
			wantContent(t, sentinel, "keep")
			wantEntries(t, outside, "ids.jsonl")
			wantEntries(t, runs, "demo")
			wantEntries(t, root, "data", "outside")
		})
	}
}

func TestWriteSnapshotRejectsExistingRunFile(t *testing.T) {
	data := t.TempDir()
	runs := filepath.Join(data, "runs")
	mkdir(t, runs)
	writeFile(t, filepath.Join(runs, "demo"), "keep")
	if _, err := WriteSnapshot(data, "demo", oneRecord); !errors.Is(err, ErrRunExists) {
		t.Errorf("err = %v, want ErrRunExists", err)
	}
	wantContent(t, filepath.Join(runs, "demo"), "keep")
	wantEntries(t, runs, "demo")
}

func TestWriteSnapshotCreatesNestedDataRoot(t *testing.T) {
	data := filepath.Join(t.TempDir(), "a", "data")
	for _, runID := range []string{"one", "two"} { // second run finds runs present
		if _, err := WriteSnapshot(data, runID, oneRecord); err != nil {
			t.Fatal(err)
		}
		wantEntries(t, filepath.Join(data, "runs", runID), "ids.jsonl")
	}
	wantEntries(t, filepath.Join(data, "runs"), "one", "two")
}

// The data root is the caller's choice; only entries inside it are confined.
func TestWriteSnapshotAllowsSymlinkedDataRoot(t *testing.T) {
	root := t.TempDir()
	mkdir(t, filepath.Join(root, "real"))
	link := filepath.Join(root, "data")
	symlink(t, "real", link)
	if _, err := WriteSnapshot(link, "demo", oneRecord); err != nil {
		t.Fatal(err)
	}
	wantEntries(t, filepath.Join(root, "real", "runs"), "demo")
}
