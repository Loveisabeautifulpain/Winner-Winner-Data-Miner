package storage

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestTournamentListing(t *testing.T) {
	const body = `{"data":[]}`
	for name, tt := range map[string]struct {
		file, content string // written after saving; empty content removes the file
		ok            bool
	}{
		"unchanged":        {"", "", true},
		"no sidecar":       {"r1.manifest.json", "", false},
		"no document":      {"r1.json", "", false},
		"changed document": {"r1.json", `{"data":[1]}`, false},
		"invalid sidecar":  {"r1.manifest.json", `{}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			s := New(root)
			if err := s.SaveListing("r1", "mock", []byte(body), time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)); err != nil {
				t.Fatal(err)
			}
			if tt.file != "" {
				path := filepath.Join(root, "bronze", "tournaments", "listings", tt.file)
				err := os.Remove(path)
				if err == nil && tt.content != "" {
					err = os.WriteFile(path, []byte(tt.content), 0o600)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			raw, err := s.Listing("r1")
			if (err == nil) != tt.ok || tt.ok && string(raw) != body {
				t.Errorf("got %s, %v", raw, err)
			}
		})
	}
}

func TestTournamentDetails(t *testing.T) {
	root := t.TempDir()
	s := New(root)
	at := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	if details, err := s.Details("r1"); err != nil || len(details) != 0 {
		t.Fatalf("empty store: %v, %v", details, err)
	}

	keys := []MatchKey{{"tournament", "m1"}}
	if err := s.SaveDetail("t1", "r1", "mock", []byte(`{"a":1}`), at, keys); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveDetail("t2", "r1", "mock", []byte(`{"b":1}`), at, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveDetail("t1", "r2", "mock", []byte(`{"c":1}`), at, nil); err != nil {
		t.Fatal(err)
	}
	details, err := s.Details("r1")
	if err != nil || len(details) != 2 || details[0].TournamentID != "t1" || !reflect.DeepEqual(details[0].MatchKeys, keys) || !details[0].FetchedAt.Equal(at) {
		t.Fatalf("got %+v, %v", details, err)
	}
	sidecar, err := os.ReadFile(filepath.Join(root, "bronze", "tournaments", "details", "t2", "r1.manifest.json"))
	if err != nil || !strings.Contains(string(sidecar), `"match_keys":[]`) {
		t.Errorf("sidecar without matches: %s, %v", sidecar, err)
	}

	// Documents are immutable, and a changed one is noticed.
	if err := s.SaveDetail("t1", "r1", "mock", []byte(`{}`), at, nil); !errors.Is(err, fs.ErrExist) {
		t.Errorf("overwrite: %v", err)
	}
	path := filepath.Join(root, filepath.FromSlash(DetailPath("t1", "r1")))
	if raw, err := os.ReadFile(path); err != nil || string(raw) != `{"a":1}` {
		t.Errorf("detail changed: %s, %v", raw, err)
	}
	if err := os.WriteFile(path, []byte(`{"a":2}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Details("r1"); err == nil {
		t.Error("changed detail accepted")
	}
}
