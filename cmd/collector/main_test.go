package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const samplesFixture = `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","id":"m1"},{"type":"match","id":"m2"}]}}}}`

func fixedNow() time.Time {
	return time.Date(2026, 12, 24, 7, 0, 0, 0, time.FixedZone("ICT", 7*3600))
}

func writeInput(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "input")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func runCLI(args ...string) (int, string) {
	var stdout, stderr bytes.Buffer
	code := run(args, &stdout, &stderr, fixedNow)
	return code, stderr.String()
}

func TestDiscoverWritesSnapshot(t *testing.T) {
	line := func(id, source string) string {
		return `{"shard":"steam","match_id":"` + id + `","source":"` + source + `","discovered_at":"2026-12-24T00:00:00Z"}` + "\n"
	}
	tests := []struct{ name, flag, content, want string }{
		{"samples fixture", "--input", samplesFixture, line("m1", "samples_file") + line("m2", "samples_file")},
		{"ids file", "--ids", " m2 \r\n\r\nm1\nm2\n", line("m2", "ids_file") + line("m1", "ids_file")},
		{"conflicting ID ignored", "--input", `{"data":{"relationships":{"matches":{"data":[{"type":"match","id":"m1","ID":"m2"}]}}}}`, line("m1", "samples_file")},
		{"empty samples", "--input", `{"data":{"relationships":{"matches":{"data":[]}}}}`, ""},
		{"empty ids file", "--ids", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "data")
			code, stderr := runCLI("discover", "--shard", "steam", tt.flag, writeInput(t, tt.content), "--data-dir", data, "--run-id", "demo")
			if code != exitOK {
				t.Fatalf("exit %d: %s", code, stderr)
			}
			got, err := os.ReadFile(filepath.Join(data, "runs", "demo", "ids.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tt.want {
				t.Fatalf("got:\n%swant:\n%s", got, tt.want)
			}
		})
	}
}

func TestDiscoverFailuresWriteNothing(t *testing.T) {
	samples := writeInput(t, samplesFixture)
	ids := writeInput(t, "m1\n")
	tests := []struct {
		name string
		args []string
		want int
	}{
		{"both inputs", []string{"--shard", "steam", "--run-id", "demo", "--input", samples, "--ids", ids}, exitUsage},
		{"no input", []string{"--shard", "steam", "--run-id", "demo"}, exitUsage},
		{"missing shard", []string{"--run-id", "demo", "--input", samples}, exitUsage},
		{"unsafe shard", []string{"--shard", "../steam", "--run-id", "demo", "--input", samples}, exitUsage},
		{"missing run ID", []string{"--shard", "steam", "--input", samples}, exitUsage},
		{"unsafe run ID", []string{"--shard", "steam", "--run-id", "../demo", "--input", samples}, exitUsage},
		{"unknown flag", []string{"--shard", "steam", "--run-id", "demo", "--input", samples, "--live"}, exitUsage},
		{"extra argument", []string{"--shard", "steam", "--run-id", "demo", "--input", samples, "extra"}, exitUsage},
		{"input not found", []string{"--shard", "steam", "--run-id", "demo", "--input", samples + ".missing"}, exitError},
		{"bad JSON", []string{"--shard", "steam", "--run-id", "demo", "--input", writeInput(t, "{")}, exitError},
		{"missing matches", []string{"--shard", "steam", "--run-id", "demo", "--input", writeInput(t, `{"data":{}}`)}, exitError},
		{"miscased matches", []string{"--shard", "steam", "--run-id", "demo", "--input", writeInput(t, `{"data":{"relationships":{"MATCHES":{"data":[]}}}}`)}, exitError},
		{"uppercase ID after valid match", []string{"--shard", "steam", "--run-id", "demo", "--input", writeInput(t, `{"data":{"relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","ID":"m2"}]}}}}`)}, exitError},
		{"unsafe match ID", []string{"--shard", "steam", "--run-id", "demo", "--ids", writeInput(t, "m1\n../m2\n")}, exitError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			args := append([]string{"discover", "--data-dir", filepath.Join(root, "data")}, tt.args...)
			code, stderr := runCLI(args...)
			if code != tt.want || stderr == "" {
				t.Errorf("exit %d, want %d; stderr %q", code, tt.want, stderr)
			}
			if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
				t.Errorf("failure left files: %v (%v)", entries, err)
			}
		})
	}
}

func TestDiscoverDoesNotOverwriteRun(t *testing.T) {
	data := t.TempDir()
	path := filepath.Join(data, "runs", "demo", "ids.jsonl")
	if code, stderr := runCLI("discover", "--shard", "steam", "--input", writeInput(t, samplesFixture), "--data-dir", data, "--run-id", "demo"); code != exitOK {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if code, _ := runCLI("discover", "--shard", "steam", "--ids", writeInput(t, "other\n"), "--data-dir", data, "--run-id", "demo"); code != exitError {
		t.Fatalf("exit %d, want %d", code, exitError)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("snapshot changed (%v):\n%s", err, after)
	}
}

func TestDiscoverInputFlagPresence(t *testing.T) {
	samples := writeInput(t, samplesFixture)
	ids := writeInput(t, "m1\n")
	tests := []struct {
		name    string
		inputs  []string
		want    int
		message string
	}{
		{"input only", []string{"--input", samples}, exitOK, ""},
		{"ids only", []string{"--ids", ids}, exitOK, ""},
		{"input then ids", []string{"--input", samples, "--ids", ids}, exitUsage, "mutually exclusive"},
		{"ids then input", []string{"--ids", ids, "--input", samples}, exitUsage, "mutually exclusive"},
		{"empty input then ids", []string{"--input=", "--ids", ids}, exitUsage, "mutually exclusive"},
		{"ids then empty input", []string{"--ids", ids, "--input="}, exitUsage, "mutually exclusive"},
		{"empty ids then input", []string{"--ids=", "--input", samples}, exitUsage, "mutually exclusive"},
		{"input then empty ids", []string{"--input", samples, "--ids="}, exitUsage, "mutually exclusive"},
		{"both empty", []string{"--input=", "--ids="}, exitUsage, "mutually exclusive"},
		{"both empty reversed", []string{"--ids=", "--input="}, exitUsage, "mutually exclusive"},
		{"empty input only", []string{"--input="}, exitUsage, "--input is empty"},
		{"empty ids only", []string{"--ids", ""}, exitUsage, "--ids is empty"},
		{"neither", nil, exitUsage, "exactly one"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			data := filepath.Join(root, "data")
			args := append([]string{"discover", "--shard", "steam", "--data-dir", data, "--run-id", "demo"}, tt.inputs...)
			code, stderr := runCLI(args...)
			if code != tt.want || !strings.Contains(stderr, tt.message) {
				t.Errorf("exit %d, want %d; stderr %q, want %q", code, tt.want, stderr, tt.message)
			}
			if tt.want == exitOK {
				if _, err := os.Stat(filepath.Join(data, "runs", "demo", "ids.jsonl")); err != nil {
					t.Error(err)
				}
			} else if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
				t.Errorf("failure left files: %v (%v)", entries, err)
			}
		})
	}
}
