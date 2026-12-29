package simulator

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

// Values of source_type.
const (
	SourceSteam      = "steam"
	SourceTournament = "tournament"
)

// Selection names the match to replay.
type Selection struct {
	SourceType string // SourceSteam or SourceTournament
	Shard      string // steam if and only if SourceType is SourceSteam
	MatchID    string

	// For tournaments only: the claimed tournament and the snapshot whose
	// snapshots/{id}/sources.jsonl proves the link.
	TournamentID      string
	SourcesSnapshotID string
}

// Validate checks the selection without reading anything.
func (s Selection) Validate() error {
	if err := discovery.ValidateComponent("shard", s.Shard); err != nil {
		return err
	}
	if err := discovery.ValidateComponent("match ID", s.MatchID); err != nil {
		return err
	}
	switch s.SourceType {
	case SourceSteam:
		if s.Shard != "steam" {
			return errors.New("source steam requires the steam shard")
		}
		if s.TournamentID != "" || s.SourcesSnapshotID != "" {
			return errors.New("source steam has no tournament")
		}
		return nil
	case SourceTournament:
		if s.Shard == "steam" {
			return errors.New("source tournament cannot use the steam shard")
		}
		if err := discovery.ValidateComponent("tournament ID", s.TournamentID); err != nil {
			return err
		}
		return discovery.ValidateComponent("sources snapshot ID", s.SourcesSnapshotID)
	}
	return errors.New("source must be steam or tournament")
}

// Manifest is the frozen input of a session. The same Bronze files and the same
// selection always have the same SnapshotID.
type Manifest struct {
	SchemaVersion int             `json:"schema_version"`
	SnapshotID    string          `json:"snapshot_id"`
	Matches       []ManifestMatch `json:"matches"` // exactly one
}

// ManifestMatch locates and pins the files of a match. Paths are relative to
// the data root.
type ManifestMatch struct {
	Shard           string  `json:"shard"`
	MatchID         string  `json:"match_id"`
	SourceType      string  `json:"source_type"`
	TournamentID    *string `json:"tournament_id"`
	ManifestPath    string  `json:"manifest_path"`
	MatchPath       string  `json:"match_path"`
	TelemetryPath   string  `json:"telemetry_path"`
	TournamentPath  *string `json:"tournament_path"`
	ManifestSHA256  string  `json:"manifest_sha256"`
	MatchSHA256     string  `json:"match_sha256"`
	TelemetrySHA256 string  `json:"telemetry_sha256"`
}

// Revision identifies the pair in headers and delivery keys.
func (m ManifestMatch) Revision() string { return m.MatchSHA256 + "." + m.TelemetrySHA256 }

// Input is a verified match held in memory. Only LoadBronze creates one, so a
// tournament input always has proven provenance.
type Input struct {
	manifest Manifest
	timeline Timeline
}

// Manifest is what the snapshot_id header refers to.
func (in Input) Manifest() Manifest { return in.manifest }

// LoadBronze reads a complete pair, checks it against its manifest and builds
// the timeline. It never writes to the data root. Events read later cannot
// change: a session keeps the one revision loaded here.
func LoadBronze(dataDir string, sel Selection) (Input, error) {
	if dataDir == "" {
		return Input{}, errors.New("data root is empty")
	}
	if err := sel.Validate(); err != nil {
		return Input{}, err
	}
	store := storage.New(dataDir)
	pair, ok := store.Manifest(sel.Shard, sel.MatchID)
	if !ok {
		return Input{}, errors.New("the match has no valid Bronze manifest")
	}
	rawManifest, err := store.Read(storage.Manifests, sel.Shard, sel.MatchID)
	if err != nil {
		return Input{}, fmt.Errorf("read manifest: %w", err)
	}
	if !store.Verify(storage.Matches, sel.Shard, sel.MatchID, pair.Match()) {
		return Input{}, errors.New("match file is missing or does not match its checksum")
	}
	telemetry, err := store.Read(storage.Telemetry, sel.Shard, sel.MatchID)
	if err != nil {
		return Input{}, fmt.Errorf("read telemetry: %w", err)
	}
	if storage.DigestOf(telemetry) != pair.Telemetry() {
		return Input{}, errors.New("telemetry file does not match its checksum")
	}

	bronze := func(kind string) string {
		return path.Join("bronze", kind, sel.Shard, sel.MatchID+".json")
	}
	match := ManifestMatch{
		Shard: sel.Shard, MatchID: sel.MatchID, SourceType: sel.SourceType,
		ManifestPath:    bronze(storage.Manifests),
		MatchPath:       bronze(storage.Matches),
		TelemetryPath:   bronze(storage.Telemetry),
		ManifestSHA256:  storage.DigestOf(rawManifest).SHA256,
		MatchSHA256:     pair.MatchSHA256,
		TelemetrySHA256: pair.TelemetrySHA256,
	}
	if sel.SourceType == SourceTournament {
		detailPath, err := proveTournament(store, dataDir, sel, match.ManifestSHA256)
		if err != nil {
			return Input{}, fmt.Errorf("tournament evidence: %w", err)
		}
		match.TournamentID, match.TournamentPath = &sel.TournamentID, &detailPath
	}
	timeline, err := ParseTimeline(telemetry)
	if err != nil {
		return Input{}, err
	}
	manifest := Manifest{SchemaVersion: SchemaVersion, Matches: []ManifestMatch{match}}
	identity, err := json.Marshal(manifest) // SnapshotID is still empty
	if err != nil {
		return Input{}, fmt.Errorf("encode input manifest: %w", err)
	}
	manifest.SnapshotID = "sim1-" + storage.DigestOf(identity).SHA256[:32]
	return Input{manifest: manifest, timeline: timeline}, nil
}

// sourceLine has the fields of sources.jsonl that prove a tournament link.
type sourceLine struct {
	Shard          string  `json:"shard"`
	MatchID        string  `json:"match_id"`
	SourceType     string  `json:"source_type"`
	TournamentID   *string `json:"tournament_id"`
	ManifestSHA256 string  `json:"manifest_sha256"`
	TournamentPath *string `json:"tournament_path"`
}

// proveTournament returns the path of a stored detail that links the match to
// the selected tournament. Several runs may have discovered the match: every
// sources line must name this tournament and the current pair, and every detail
// must prove the link. The first path in byte order is returned, whatever the
// order of the lines.
func proveTournament(store *storage.Store, dataDir string, sel Selection, manifestSHA256 string) (string, error) {
	raw, err := os.ReadFile(storage.SourcesPath(dataDir, sel.SourcesSnapshotID))
	if err != nil {
		return "", errors.New("sources.jsonl cannot be read")
	}
	var detailPaths []string // distinct
	for _, text := range bytes.Split(raw, []byte("\n")) {
		if len(bytes.TrimSpace(text)) == 0 {
			continue
		}
		var line sourceLine
		if json.Unmarshal(text, &line) != nil {
			return "", errors.New("sources.jsonl has an invalid line")
		}
		if line.SourceType != SourceTournament || line.Shard != sel.Shard || line.MatchID != sel.MatchID {
			continue
		}
		if line.TournamentID == nil || line.TournamentPath == nil || *line.TournamentID != sel.TournamentID {
			return "", errors.New("the match is not linked to this tournament alone")
		}
		if line.ManifestSHA256 != manifestSHA256 {
			return "", errors.New("the link is about another revision of the pair")
		}
		if !slices.Contains(detailPaths, *line.TournamentPath) {
			detailPaths = append(detailPaths, *line.TournamentPath)
		}
	}
	if len(detailPaths) == 0 {
		return "", errors.New("the match has no tournament link")
	}
	slices.Sort(detailPaths)
	for _, detailPath := range detailPaths {
		if err := proveDetail(store, sel, detailPath); err != nil {
			return "", err
		}
	}
	return detailPaths[0], nil
}

// proveDetail checks that detailPath is a stored detail of the selected
// tournament that refers to the match, and that no detail of another tournament
// in the same run does.
func proveDetail(store *storage.Store, sel Selection, detailPath string) error {
	runID := strings.TrimSuffix(path.Base(detailPath), ".json")
	if discovery.ValidateComponent("run ID", runID) != nil || storage.DetailPath(sel.TournamentID, runID) != detailPath {
		return errors.New("tournament_path is not a detail of this tournament")
	}
	details, err := store.Details(runID) // verifies checksums
	if err != nil {
		return errors.New("the stored details are damaged")
	}
	proven := false
	for _, detail := range details {
		if !refersTo(detail, sel) {
			continue
		}
		if detail.TournamentID != sel.TournamentID {
			return errors.New("several tournaments claim the match")
		}
		proven = true
	}
	if !proven {
		return errors.New("the stored detail does not refer to the match")
	}
	return nil
}

// refersTo requires the document and match_keys to agree, because only the
// document has a checksum and only match_keys has the shard.
func refersTo(detail storage.DetailManifest, sel Selection) bool {
	ids, _, err := discovery.ParseTournament(detail.Document, detail.TournamentID)
	if err != nil {
		return false
	}
	inDocument, inKeys := false, false
	for _, id := range ids {
		inDocument = inDocument || id == sel.MatchID
	}
	for _, key := range detail.MatchKeys {
		inKeys = inKeys || key == storage.MatchKey{Shard: sel.Shard, MatchID: sel.MatchID}
	}
	return inDocument && inKeys
}
