// Package discovery turns a list of PUBG match IDs into an immutable,
// deduplicated snapshot on the local filesystem. It never uses the network.
package discovery

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Source values recorded in a snapshot.
const (
	SourceSamplesFile = "samples_file"
	SourceIDsFile     = "ids_file"
)

// Record is one line of runs/{run_id}/ids.jsonl.
type Record struct {
	Shard        string    `json:"shard"`
	MatchID      string    `json:"match_id"`
	Source       string    `json:"source"`
	DiscoveredAt time.Time `json:"discovered_at"`
}

// ValidateComponent reports whether value is safe to use as a single path
// component: non-empty ASCII letters, digits, hyphens and underscores.
func ValidateComponent(name, value string) error {
	if value == "" {
		return fmt.Errorf("%s is empty", name)
	}
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
		default:
			return fmt.Errorf("%s %q contains unsafe character %q (allowed: A-Z a-z 0-9 - _)", name, value, r)
		}
	}
	return nil
}

// ParseSamples extracts match IDs, in order and with duplicates, from a
// JSON:API Samples document. An empty matches array is valid; a missing or
// null one is not.
func ParseSamples(raw []byte) ([]string, error) {
	var doc struct {
		Data *struct {
			Relationships struct {
				Matches *struct {
					Data *[]struct {
						Type string `json:"type"`
						ID   string `json:"id"`
					} `json:"data"`
				} `json:"matches"`
			} `json:"relationships"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("invalid samples JSON: %w", err)
	}
	if doc.Data == nil || doc.Data.Relationships.Matches == nil || doc.Data.Relationships.Matches.Data == nil {
		return nil, errors.New("samples JSON has no data.relationships.matches.data array")
	}
	matches := *doc.Data.Relationships.Matches.Data
	ids := make([]string, 0, len(matches))
	for i, m := range matches {
		if m.Type != "match" {
			return nil, fmt.Errorf("matches.data[%d]: type is %q, want \"match\"", i, m.Type)
		}
		if err := ValidateComponent("match ID", m.ID); err != nil {
			return nil, fmt.Errorf("matches.data[%d]: %w", i, err)
		}
		ids = append(ids, m.ID)
	}
	return ids, nil
}

// ParseIDs reads one match ID per line, in order and with duplicates.
// Surrounding whitespace is trimmed and blank lines are skipped.
func ParseIDs(raw []byte) ([]string, error) {
	var ids []string
	for i, line := range strings.Split(string(raw), "\n") {
		id := strings.TrimSpace(line)
		if id == "" {
			continue
		}
		if err := ValidateComponent("match ID", id); err != nil {
			return nil, fmt.Errorf("line %d: %w", i+1, err)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// BuildRecords keeps the first occurrence of each ID and stamps every record
// with the same UTC discovery time.
func BuildRecords(shard, source string, ids []string, now time.Time) []Record {
	seen := make(map[string]struct{}, len(ids))
	records := make([]Record, 0, len(ids))
	for _, id := range ids {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		records = append(records, Record{Shard: shard, MatchID: id, Source: source, DiscoveredAt: now.UTC()})
	}
	return records
}
