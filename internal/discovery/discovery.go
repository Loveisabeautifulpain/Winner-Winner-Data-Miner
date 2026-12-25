// Package discovery turns a list of PUBG match IDs into an immutable,
// deduplicated snapshot on the local filesystem. It never uses the network.
package discovery

import (
	"encoding/json"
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
// null one is not. Field names are matched exactly, including case, and
// unrelated fields are ignored.
func ParseSamples(raw []byte) ([]string, error) {
	if !json.Valid(raw) {
		// Unmarshal reports where the syntax error is.
		return nil, fmt.Errorf("invalid samples JSON: %w", json.Unmarshal(raw, new(any)))
	}
	node := json.RawMessage(raw)
	path := ""
	for _, name := range []string{"data", "relationships", "matches", "data"} {
		path = strings.TrimPrefix(path+"."+name, ".")
		var err error
		if node, err = field(node, name); err != nil {
			return nil, fmt.Errorf("invalid samples JSON: %s: %w", path, err)
		}
	}
	var matches []json.RawMessage
	if err := json.Unmarshal(node, &matches); err != nil {
		return nil, fmt.Errorf("invalid samples JSON: %s: %w", path, err)
	}
	if matches == nil {
		return nil, fmt.Errorf("invalid samples JSON: %s is null, want an array", path)
	}

	ids := make([]string, 0, len(matches))
	for i, m := range matches {
		id, err := parseMatch(m)
		if err != nil {
			return nil, fmt.Errorf("matches.data[%d]: %w", i, err)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

func parseMatch(raw json.RawMessage) (string, error) {
	typ, err := stringField(raw, "type")
	if err != nil {
		return "", err
	}
	if typ != "match" {
		return "", fmt.Errorf("type is %q, want \"match\"", typ)
	}
	id, err := stringField(raw, "id")
	if err != nil {
		return "", err
	}
	return id, ValidateComponent("match ID", id)
}

// field returns the member of a JSON object whose name is exactly name.
// Decoding into a struct would also accept names that differ only in case.
func field(object json.RawMessage, name string) (json.RawMessage, error) {
	var members map[string]json.RawMessage
	if err := json.Unmarshal(object, &members); err != nil {
		return nil, err
	}
	value, ok := members[name]
	if !ok {
		return nil, fmt.Errorf("missing field %q", name)
	}
	return value, nil
}

func stringField(object json.RawMessage, name string) (string, error) {
	raw, err := field(object, name)
	if err != nil {
		return "", err
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", fmt.Errorf("field %q: %w", name, err)
	}
	return value, nil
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
