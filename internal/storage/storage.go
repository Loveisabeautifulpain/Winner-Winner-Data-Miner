// Package storage keeps Bronze pairs on the local filesystem together with a
// manifest that makes them verifiable.
//
// Files are replaced one at a time by atomic rename, in the order telemetry,
// match, manifest. After a crash at any point, one of these holds:
//   - a valid manifest is present, and its checksums reveal every file that
//     was replaced after it was written;
//   - no valid manifest is present, and nothing proves that the telemetry file
//     belongs to the match file next to it.
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"
)

// Kinds of Bronze files. Each is a directory under bronze.
const (
	Matches   = "matches"
	Telemetry = "telemetry"
	Manifests = "manifests"
)

const (
	// SchemaVersion of Manifest.
	SchemaVersion = 1
	// StatusComplete is the only status a manifest is written with.
	StatusComplete = "complete"
	// VerifiedByAssetLink means the telemetry was tied to the match by the
	// asset reference in the match document, not by an ID inside it.
	VerifiedByAssetLink = "asset_link"
)

// Manifest is bronze/manifests/{shard}/{match_id}.json.
type Manifest struct {
	SchemaVersion         int       `json:"schema_version"`
	Shard                 string    `json:"shard"`
	MatchID               string    `json:"match_id"`
	FetchedAt             time.Time `json:"fetched_at"` // when the pair was completed
	MatchBytes            int64     `json:"match_bytes"`
	TelemetryBytes        int64     `json:"telemetry_bytes"`
	MatchSHA256           string    `json:"match_sha256"`
	TelemetrySHA256       string    `json:"telemetry_sha256"`
	TelemetryVerification string    `json:"telemetry_verification"`
	Status                string    `json:"status"`
}

// Digest identifies file content.
type Digest struct {
	Bytes  int64
	SHA256 string // lowercase hex
}

// DigestOf returns the digest of data.
func DigestOf(data []byte) Digest {
	sum := sha256.Sum256(data)
	return Digest{Bytes: int64(len(data)), SHA256: hex.EncodeToString(sum[:])}
}

// Match is the digest of the match file the manifest describes.
func (m Manifest) Match() Digest { return Digest{m.MatchBytes, m.MatchSHA256} }

// Telemetry is the digest of the telemetry file the manifest describes.
func (m Manifest) Telemetry() Digest { return Digest{m.TelemetryBytes, m.TelemetrySHA256} }

// Store reads and writes the Bronze files under one data root. Shards and
// match IDs must have passed discovery.ValidateComponent.
type Store struct{ root string }

// New returns a store for a trusted data root.
func New(dataDir string) *Store { return &Store{root: dataDir} }

// Prepare creates the directories for a shard.
func (s *Store) Prepare(shard string) error {
	for _, kind := range []string{Matches, Telemetry, Manifests} {
		if err := EnsureDir(s.root, "bronze", kind, shard); err != nil {
			return err
		}
	}
	return nil
}

// Path is where a Bronze file lives.
func (s *Store) Path(kind, shard, matchID string) string {
	return filepath.Join(s.root, "bronze", kind, shard, matchID+".json")
}

var claims = struct {
	sync.Mutex
	active map[string]chan struct{}
}{active: map[string]chan struct{}{}}

// Claim gives the caller sole ownership of one match within this process,
// waiting for the current owner if there is one. Call release when done.
func (s *Store) Claim(ctx context.Context, shard, matchID string) (release func(), err error) {
	key := s.Path(Manifests, shard, matchID)
	if abs, err := filepath.Abs(key); err == nil {
		key = abs
	}
	return ClaimKey(ctx, key)
}

// ClaimKey serializes writers sharing a local path or an object key in this process.
func ClaimKey(ctx context.Context, key string) (func(), error) {
	for {
		claims.Lock()
		owner, busy := claims.active[key]
		if !busy {
			mine := make(chan struct{})
			claims.active[key] = mine
			claims.Unlock()
			return func() {
				claims.Lock()
				delete(claims.active, key)
				claims.Unlock()
				close(mine)
			}, nil
		}
		claims.Unlock()
		select {
		case <-owner:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Manifest returns the manifest of a pair. ok is false if it is missing,
// malformed, incomplete or about something else. Without fetched_at and a known
// telemetry_verification, matching checksums do not prove a complete pair.
func (s *Store) Manifest(shard, matchID string) (m Manifest, ok bool) {
	raw, err := s.Read(Manifests, shard, matchID)
	if err != nil {
		return Manifest{}, false
	}
	return ParseManifest(raw, shard, matchID)
}

// ParseManifest applies the same completeness rules to every storage backend.
func ParseManifest(raw []byte, shard, matchID string) (m Manifest, ok bool) {
	if json.Unmarshal(raw, &m) != nil {
		return Manifest{}, false
	}
	ok = m.SchemaVersion == SchemaVersion && m.Status == StatusComplete &&
		m.Shard == shard && m.MatchID == matchID &&
		!m.FetchedAt.IsZero() && m.TelemetryVerification == VerifiedByAssetLink &&
		m.MatchBytes > 0 && m.TelemetryBytes > 0 &&
		len(m.MatchSHA256) == sha256.Size*2 && len(m.TelemetrySHA256) == sha256.Size*2
	return m, ok
}

// Read returns the content of a Bronze file, which must be a regular file.
func (s *Store) Read(kind, shard, matchID string) ([]byte, error) {
	file, err := openRegular(s.Path(kind, shard, matchID))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return io.ReadAll(file)
}

// Verify reports whether a Bronze file has exactly the given content.
func (s *Store) Verify(kind, shard, matchID string, want Digest) bool {
	file, err := openRegular(s.Path(kind, shard, matchID))
	if err != nil {
		return false
	}
	defer file.Close()
	hash := sha256.New()
	n, err := io.Copy(hash, file)
	return err == nil && Digest{n, hex.EncodeToString(hash.Sum(nil))} == want
}

func openRegular(path string) (*os.File, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	return os.Open(path)
}

// rename is replaced by tests to stop a publication halfway.
var rename = os.Rename

// Publish writes the parts of a pair that changed and then the manifest m. A
// nil match or telemetry keeps the file in place, which m must describe.
// Everything is staged and synced before the first file is replaced.
func (s *Store) Publish(match, telemetry []byte, m Manifest) error {
	manifest, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("encode manifest: %w", err)
	}
	type file struct{ kind, path, staged string }
	var files []file
	defer func() {
		for _, f := range files {
			os.Remove(f.staged) // already gone if it was published
		}
	}()
	for _, part := range []struct {
		kind string
		data []byte
	}{{Telemetry, telemetry}, {Matches, match}, {Manifests, append(manifest, '\n')}} {
		if part.data == nil {
			continue
		}
		path := s.Path(part.kind, m.Shard, m.MatchID)
		// Find this before replacing the other files.
		if info, err := os.Lstat(path); err == nil && info.IsDir() {
			return fmt.Errorf("write %s file: target is a directory", part.kind)
		}
		staged, err := stage(filepath.Dir(path), part.data)
		if err != nil {
			return fmt.Errorf("stage %s file: %w", part.kind, err)
		}
		files = append(files, file{part.kind, path, staged})
	}
	for _, f := range files {
		if err := publish(f.staged, f.path); err != nil {
			return fmt.Errorf("publish %s file: %w", f.kind, err)
		}
	}
	return nil
}

// WriteFile atomically replaces path with data.
func WriteFile(path string, data []byte) error {
	staged, err := stage(filepath.Dir(path), data)
	if err != nil {
		return err
	}
	defer os.Remove(staged)
	return publish(staged, path)
}

// stage writes data to a new synced file in dir, readable by the owner only.
func stage(dir string, data []byte) (path string, err error) {
	file, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return "", err
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		os.Remove(file.Name())
		return "", err
	}
	return file.Name(), nil
}

// publish renames and syncs the directory, so renames reach the disk in order.
func publish(staged, path string) error {
	if err := rename(staged, path); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		return nil // directories cannot be synced there
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// EnsureDir creates root/parts... and requires every part to be a real
// directory, so a symlink inside the data root cannot redirect writes.
func EnsureDir(root string, parts ...string) error {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return fmt.Errorf("create data root: %w", err)
	}
	dir := root
	for _, part := range parts {
		dir = filepath.Join(dir, part)
		if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("create directory: %w", err)
		}
		info, err := os.Lstat(dir)
		if err != nil {
			return fmt.Errorf("check directory: %w", err)
		}
		if !info.IsDir() {
			return fmt.Errorf("%s is a symlink or a file, want a real directory", dir)
		}
	}
	return nil
}
