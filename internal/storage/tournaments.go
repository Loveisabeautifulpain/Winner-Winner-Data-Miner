package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"time"
)

// ListingManifest is the sidecar of bronze/tournaments/listings/{run_id}.json.
// Its name, {run_id}.manifest.json, cannot be that of a run.
type ListingManifest struct {
	SchemaVersion int       `json:"schema_version"`
	RunID         string    `json:"run_id"`
	Evidence      string    `json:"evidence"` // "mock" or "live"
	FetchedAt     time.Time `json:"fetched_at"`
	Bytes         int64     `json:"bytes"`
	SHA256        string    `json:"sha256"`
}

// DetailManifest is the sidecar of
// bronze/tournaments/details/{tournament_id}/{run_id}.json.
type DetailManifest struct {
	ListingManifest
	TournamentID string     `json:"tournament_id"`
	MatchKeys    []MatchKey `json:"match_keys"` // distinct, never null
	// Document is set by Details only: the bytes that the checksum covers.
	Document []byte `json:"-"`
}

// MatchKey identifies a match.
type MatchKey struct {
	Shard   string `json:"shard"`
	MatchID string `json:"match_id"`
}

// DetailPath is where a detail document lives, relative to the data root and
// with forward slashes.
func DetailPath(tournamentID, runID string) string {
	return path.Join("bronze", "tournaments", "details", tournamentID, runID+".json")
}

// SourcesPath is where SaveSources writes.
func SourcesPath(dataDir, snapshotID string) string {
	return filepath.Join(dataDir, "snapshots", snapshotID, "sources.jsonl")
}

// SaveListing stores a listing unchanged and then its sidecar. Neither may
// exist. IDs here and below must have passed discovery.ValidateComponent.
func (s *Store) SaveListing(runID, evidence string, raw []byte, fetchedAt time.Time) error {
	return s.saveWithSidecar(raw, listingManifest(runID, evidence, raw, fetchedAt), runID, "bronze", "tournaments", "listings")
}

// SaveDetail stores a detail document unchanged and then its sidecar.
func (s *Store) SaveDetail(tournamentID, runID, evidence string, raw []byte, fetchedAt time.Time, keys []MatchKey) error {
	m := DetailManifest{
		ListingManifest: listingManifest(runID, evidence, raw, fetchedAt),
		TournamentID:    tournamentID,
		MatchKeys:       append([]MatchKey{}, keys...),
	}
	return s.saveWithSidecar(raw, m, runID, "bronze", "tournaments", "details", tournamentID)
}

// SaveSources writes snapshots/{snapshot_id}/sources.jsonl, which must not
// exist.
func (s *Store) SaveSources(snapshotID string, lines []byte) error {
	return s.publishNew(lines, "sources.jsonl", "snapshots", snapshotID)
}

// Listing returns the listing stored by a run, after checking it against its
// sidecar.
func (s *Store) Listing(runID string) ([]byte, error) {
	listing, _, err := s.ListingWithManifest(runID)
	return listing, err
}

// ListingWithManifest is Listing that also returns the sidecar. The checksum
// does not cover the evidence in it.
func (s *Store) ListingWithManifest(runID string) ([]byte, ListingManifest, error) {
	dir := filepath.Join(s.root, "bronze", "tournaments", "listings")
	raw, err := readRegular(filepath.Join(dir, runID+".manifest.json"))
	if err != nil {
		return nil, ListingManifest{}, fmt.Errorf("read listing manifest: %w", err)
	}
	var m ListingManifest
	if json.Unmarshal(raw, &m) != nil || m.SchemaVersion != SchemaVersion || m.RunID != runID {
		return nil, ListingManifest{}, errors.New("listing manifest is invalid")
	}
	listing, err := readRegular(filepath.Join(dir, runID+".json"))
	if err != nil {
		return nil, ListingManifest{}, fmt.Errorf("read tournament listing: %w", err)
	}
	if DigestOf(listing) != (Digest{m.Bytes, m.SHA256}) {
		return nil, ListingManifest{}, errors.New("tournament listing does not match its checksum")
	}
	return listing, m, nil
}

// Details returns the sidecars of all details stored by a run, after checking
// each against its document. The checksum does not cover match_keys, and a
// document without a sidecar is left out: callers must check both.
func (s *Store) Details(runID string) ([]DetailManifest, error) {
	root := filepath.Join(s.root, "bronze", "tournaments", "details")
	entries, err := os.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list tournament details: %w", err)
	}
	var details []DetailManifest
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		raw, err := readRegular(filepath.Join(root, entry.Name(), runID+".manifest.json"))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read tournament manifest: %w", err)
		}
		var m DetailManifest
		if json.Unmarshal(raw, &m) != nil || m.SchemaVersion != SchemaVersion || m.RunID != runID || m.TournamentID != entry.Name() {
			return nil, errors.New("tournament manifest is invalid")
		}
		detail, err := readRegular(filepath.Join(root, entry.Name(), runID+".json"))
		if err != nil {
			return nil, fmt.Errorf("read tournament detail: %w", err)
		}
		if DigestOf(detail) != (Digest{m.Bytes, m.SHA256}) {
			return nil, errors.New("tournament detail does not match its checksum")
		}
		m.Document = detail
		details = append(details, m)
	}
	return details, nil
}

func listingManifest(runID, evidence string, raw []byte, fetchedAt time.Time) ListingManifest {
	d := DigestOf(raw)
	return ListingManifest{
		SchemaVersion: SchemaVersion, RunID: runID, Evidence: evidence,
		FetchedAt: fetchedAt.UTC(), Bytes: d.Bytes, SHA256: d.SHA256,
	}
}

func (s *Store) saveWithSidecar(raw []byte, manifest any, runID string, dirs ...string) error {
	sidecar, err := json.Marshal(manifest)
	if err != nil {
		return fmt.Errorf("encode tournament manifest: %w", err)
	}
	if err := s.publishNew(raw, runID+".json", dirs...); err != nil {
		return err
	}
	return s.publishNew(append(sidecar, '\n'), runID+".manifest.json", dirs...)
}

// publishNew atomically writes a file that must not exist yet. Like the rest
// of the package it relies on one process owning the data root.
func (s *Store) publishNew(data []byte, name string, dirs ...string) error {
	if err := EnsureDir(s.root, dirs...); err != nil {
		return err
	}
	target := filepath.Join(s.root, filepath.Join(dirs...), name)
	if _, err := os.Lstat(target); err == nil {
		return fmt.Errorf("write %s: %w", name, fs.ErrExist)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("check %s: %w", name, err)
	}
	if err := WriteFile(target, data); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	return nil
}

func readRegular(path string) ([]byte, error) {
	file, err := openRegular(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return io.ReadAll(file)
}
