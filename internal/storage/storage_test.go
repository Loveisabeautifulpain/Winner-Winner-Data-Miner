package storage

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func manifestFor(match, telemetry string) Manifest {
	m, t := DigestOf([]byte(match)), DigestOf([]byte(telemetry))
	return Manifest{
		SchemaVersion: SchemaVersion, Shard: "steam", MatchID: "m1", FetchedAt: time.Unix(0, 0).UTC(),
		MatchBytes: m.Bytes, MatchSHA256: m.SHA256, TelemetryBytes: t.Bytes, TelemetrySHA256: t.SHA256,
		TelemetryVerification: VerifiedByAssetLink, Status: StatusComplete,
	}
}

func newStore(t *testing.T) *Store {
	t.Helper()
	s := New(t.TempDir())
	if err := s.Prepare("steam"); err != nil {
		t.Fatal(err)
	}
	return s
}

func publishPair(t *testing.T, s *Store, match, telemetry string) {
	t.Helper()
	if err := s.Publish([]byte(match), []byte(telemetry), manifestFor(match, telemetry)); err != nil {
		t.Fatal(err)
	}
}

func wantContent(t *testing.T, s *Store, kind, want string) {
	t.Helper()
	got, err := s.Read(kind, "steam", "m1")
	if want == "" {
		if !os.IsNotExist(err) {
			t.Errorf("%s = %q (%v), want no file", kind, got, err)
		}
	} else if err != nil || string(got) != want {
		t.Errorf("%s = %q (%v), want %q", kind, got, err, want)
	}
}

func wantNoTemporaryFiles(t *testing.T, s *Store) {
	t.Helper()
	left, err := filepath.Glob(filepath.Join(s.root, "bronze", "*", "steam", ".tmp-*"))
	if err != nil || len(left) != 0 {
		t.Errorf("temporary files left: %v (%v)", left, err)
	}
}

func TestPublishAndVerify(t *testing.T) {
	s := newStore(t)
	publishPair(t, s, "match", "telemetry")
	m, ok := s.Manifest("steam", "m1")
	if !ok || m != manifestFor("match", "telemetry") {
		t.Errorf("manifest %+v, ok %v", m, ok)
	}
	if !s.Verify(Matches, "steam", "m1", m.Match()) || !s.Verify(Telemetry, "steam", "m1", m.Telemetry()) {
		t.Error("published files do not match the manifest")
	}
	if s.Verify(Matches, "steam", "m1", m.Telemetry()) || s.Verify(Matches, "steam", "m2", m.Match()) {
		t.Error("verified the wrong content")
	}
	wantNoTemporaryFiles(t, s)

	// A nil part stays in place.
	if err := s.Publish(nil, []byte("telemetry 2"), manifestFor("match", "telemetry 2")); err != nil {
		t.Fatal(err)
	}
	wantContent(t, s, Matches, "match")
	wantContent(t, s, Telemetry, "telemetry 2")
}

// Whatever step is the last one, the state left behind must not pass for a pair
// made of old and new files.
func TestPublishInterrupted(t *testing.T) {
	for _, tt := range []struct {
		name                     string
		hadPair                  bool
		failAt                   int // rename call
		match, telemetry         string
		matchGood, telemetryGood bool // according to the old manifest
	}{
		{"old pair, before telemetry", true, 1, "old match", "old telemetry", true, true},
		{"old pair, before match", true, 2, "old match", "new telemetry", true, false},
		{"old pair, before manifest", true, 3, "new match", "new telemetry", false, false},
		{"fresh, before telemetry", false, 1, "", "", false, false},
		{"fresh, before match", false, 2, "", "new telemetry", false, false},
		{"fresh, before manifest", false, 3, "new match", "new telemetry", false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := newStore(t)
			if tt.hadPair {
				publishPair(t, s, "old match", "old telemetry")
			}
			calls := 0
			rename = func(from, to string) error {
				if calls++; calls >= tt.failAt {
					return errors.New("synthetic rename failure")
				}
				return os.Rename(from, to)
			}
			t.Cleanup(func() { rename = os.Rename })
			if err := s.Publish([]byte("new match"), []byte("new telemetry"), manifestFor("new match", "new telemetry")); err == nil {
				t.Fatal("no error")
			}
			wantContent(t, s, Matches, tt.match)
			wantContent(t, s, Telemetry, tt.telemetry)
			wantNoTemporaryFiles(t, s)
			m, ok := s.Manifest("steam", "m1")
			if ok != tt.hadPair {
				t.Fatalf("manifest ok = %v, want %v", ok, tt.hadPair)
			}
			if got := s.Verify(Matches, "steam", "m1", m.Match()); got != tt.matchGood {
				t.Errorf("match verified = %v, want %v", got, tt.matchGood)
			}
			if got := s.Verify(Telemetry, "steam", "m1", m.Telemetry()); got != tt.telemetryGood {
				t.Errorf("telemetry verified = %v, want %v", got, tt.telemetryGood)
			}
		})
	}
}

func TestPublishFindsDirectoryBeforeReplacing(t *testing.T) {
	s := newStore(t)
	if err := os.Mkdir(s.Path(Matches, "steam", "m1"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := s.Publish([]byte("match"), []byte("telemetry"), manifestFor("match", "telemetry")); err == nil {
		t.Error("no error")
	}
	wantContent(t, s, Telemetry, "")
	wantNoTemporaryFiles(t, s)
}

func TestManifestRejected(t *testing.T) {
	for name, change := range map[string]func(*Manifest){
		"version":              func(m *Manifest) { m.SchemaVersion = 2 },
		"shard":                func(m *Manifest) { m.Shard = "kakao" },
		"match ID":             func(m *Manifest) { m.MatchID = "m2" },
		"status":               func(m *Manifest) { m.Status = "partial" },
		"no size":              func(m *Manifest) { m.MatchBytes = 0 },
		"no checksum":          func(m *Manifest) { m.TelemetrySHA256 = "" },
		"no fetch time":        func(m *Manifest) { m.FetchedAt = time.Time{} },
		"no verification":      func(m *Manifest) { m.TelemetryVerification = "" },
		"unknown verification": func(m *Manifest) { m.TelemetryVerification = "file_name" },
	} {
		t.Run(name, func(t *testing.T) {
			s := newStore(t)
			publishPair(t, s, "match", "telemetry")
			m, _ := s.Manifest("steam", "m1")
			change(&m)
			// Publish derives the path from the manifest, so write it by hand.
			raw, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			if err := WriteFile(s.Path(Manifests, "steam", "m1"), raw); err != nil {
				t.Fatal(err)
			}
			if _, ok := s.Manifest("steam", "m1"); ok {
				t.Error("accepted")
			}
		})
	}
}

func TestReadRefusesSymlink(t *testing.T) {
	s := newStore(t)
	target := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(target, []byte("match"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, s.Path(Matches, "steam", "m1")); err != nil {
		t.Skipf("platform limitation: cannot create symlinks here: %v", err)
	}
	if _, err := s.Read(Matches, "steam", "m1"); err == nil || s.Verify(Matches, "steam", "m1", DigestOf([]byte("match"))) {
		t.Error("followed a symlink")
	}
	publishPair(t, s, "new", "telemetry")
	if got, err := os.ReadFile(target); err != nil || string(got) != "match" {
		t.Errorf("wrote through the symlink: %q (%v)", got, err)
	}
}

func TestClaim(t *testing.T) {
	s := newStore(t)
	release, err := s.Claim(context.Background(), "steam", "m1")
	if err != nil {
		t.Fatal(err)
	}
	other, err := s.Claim(context.Background(), "kakao", "m1")
	if err != nil {
		t.Fatal(err)
	}
	other()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := New(s.root).Claim(canceled, "steam", "m1"); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want canceled while the match is owned", err)
	}
	release()

	owners, most := 0, 0
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, err := s.Claim(context.Background(), "steam", "m1")
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			owners++
			most = max(most, owners)
			mu.Unlock()
			mu.Lock()
			owners--
			mu.Unlock()
			release()
		}()
	}
	wg.Wait()
	if most != 1 {
		t.Errorf("%d owners at once", most)
	}
}
