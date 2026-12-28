package discovery

import (
	"encoding/json"
	"errors"
	"fmt"
)

// Sources of match IDs found through tournaments.
const (
	SourceTournamentMock = "tournament_mock" // through a mock transport
	SourceTournamentLive = "tournament_live" // from the real network, one match of one selected tournament
)

// ErrTournamentMismatch means a detail document is about another tournament.
var ErrTournamentMismatch = errors.New("data.id is not the requested tournament")

// ParseTournaments extracts tournament IDs, in order and with duplicates, from
// a JSON:API list. Like ParseSamples, it accepts an empty array but not a
// missing or null one, and its errors never quote a value.
func ParseTournaments(raw []byte) ([]string, error) {
	data, err := Field(raw, "data")
	if err != nil {
		return nil, errors.New("data is missing")
	}
	items, ok := array(data)
	if !ok {
		return nil, errors.New("data is not an array")
	}
	ids := make([]string, 0, len(items))
	for i, item := range items {
		id, err := parseTournamentID(item)
		if err != nil {
			return nil, fmt.Errorf("data[%d]: %w", i, err)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// ParseTournament extracts the match IDs, in order and with duplicates, that
// the detail document of tournament id refers to. hasMatches is false if the
// document has no match relationship at all, which differs from an empty one.
func ParseTournament(raw []byte, id string) (matchIDs []string, hasMatches bool, err error) {
	node, err := Field(raw, "data")
	if err != nil {
		return nil, false, errors.New("data is missing")
	}
	got, err := parseTournamentID(node)
	if err != nil {
		return nil, false, fmt.Errorf("data: %w", err)
	}
	if got != id {
		return nil, false, ErrTournamentMismatch
	}
	for _, name := range []string{"relationships", "matches", "data"} {
		if node, err = Field(node, name); err != nil {
			return nil, false, nil
		}
	}
	if string(node) == "null" {
		return nil, false, nil
	}
	items, ok := array(node)
	if !ok {
		return nil, false, errors.New("data.relationships.matches.data is not an array")
	}
	for i, item := range items {
		matchID, err := parseMatch(item)
		if err != nil {
			return nil, false, fmt.Errorf("data.relationships.matches.data[%d]: %w", i, err)
		}
		matchIDs = append(matchIDs, matchID)
	}
	return matchIDs, true, nil
}

func parseTournamentID(raw json.RawMessage) (string, error) {
	if typ, err := StringField(raw, "type"); err != nil || typ != "tournament" {
		return "", errors.New("type is not \"tournament\"")
	}
	id, err := StringField(raw, "id")
	if err != nil || ValidateComponent("tournament ID", id) != nil {
		return "", errors.New("id is missing, empty or contains an unsafe character")
	}
	return id, nil
}

// array reports false for anything but a JSON array, including null.
func array(raw json.RawMessage) ([]json.RawMessage, bool) {
	var items []json.RawMessage
	if json.Unmarshal(raw, &items) != nil || items == nil {
		return nil, false
	}
	return items, true
}
