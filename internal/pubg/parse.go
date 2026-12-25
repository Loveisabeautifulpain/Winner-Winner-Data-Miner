package pubg

import (
	"bytes"
	"encoding/json"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
)

// knownEvents are the event types listed in docs/research/telemetry.md. _T is
// compared exactly, including case.
var knownEvents = map[string]bool{
	"LogMatchStart":        true,
	"LogMatchEnd":          true,
	"LogPlayerAttack":      true,
	"LogPlayerTakeDamage":  true,
	"LogPlayerMakeGroggy":  true,
	"LogPlayerRevive":      true,
	"LogPlayerKillV2":      true,
	"LogPlayerPosition":    true,
	"LogGameStatePeriodic": true,
	"LogPhaseChange":       true,
}

// validJSON also requires valid UTF-8, because json.Valid accepts any byte from
// 0x80 up inside a string.
func validJSON(raw []byte) bool {
	return utf8.Valid(raw) && json.Valid(raw)
}

// shardMatches checks data.attributes.shardId when the response has one.
func shardMatches(data json.RawMessage, shard string) bool {
	attributes, err := discovery.Field(data, "attributes")
	if err != nil {
		return true
	}
	raw, err := discovery.Field(attributes, "shardId")
	if err != nil {
		return true
	}
	var got *string
	return json.Unmarshal(raw, &got) == nil && (got == nil || *got == shard)
}

// resolveTelemetryURL validates a match document and joins its asset
// references with included by type and ID. It returns a reason on failure.
func resolveTelemetryURL(raw []byte, shard, matchID string) (telemetryURL, reason string) {
	if !validJSON(raw) {
		return "", ReasonInvalidJSON
	}
	data, err := discovery.Field(raw, "data")
	if err != nil {
		return "", ReasonInvalidSchema
	}
	if typ, err := discovery.StringField(data, "type"); err != nil || typ != "match" {
		return "", ReasonInvalidSchema
	}
	id, err := discovery.StringField(data, "id")
	if err != nil {
		return "", ReasonInvalidSchema
	}
	if id != matchID {
		return "", ReasonIDMismatch
	}
	if !shardMatches(data, shard) {
		return "", ReasonShardMismatch
	}

	wanted, reason := assetRefs(data)
	if reason != "" {
		return "", reason
	}
	included, err := discovery.Field(raw, "included")
	if err != nil {
		return "", ReasonAssetMissing
	}
	var resources []json.RawMessage
	if json.Unmarshal(included, &resources) != nil {
		return "", ReasonInvalidSchema
	}
	urls := map[string]bool{}
	resolved := map[string]bool{}
	for _, resource := range resources {
		typ, typErr := discovery.StringField(resource, "type")
		id, idErr := discovery.StringField(resource, "id")
		if typErr != nil || idErr != nil || typ != "asset" || !wanted[id] {
			continue
		}
		attributes, err := discovery.Field(resource, "attributes")
		if err != nil {
			continue
		}
		if u, err := discovery.StringField(attributes, "URL"); err == nil && u != "" {
			urls[u] = true
			resolved[id] = true
			telemetryURL = u
		}
	}
	switch {
	case len(resolved) < len(wanted):
		return "", ReasonAssetMissing
	case len(urls) > 1:
		return "", ReasonAssetAmbiguous
	}
	if u, err := url.Parse(telemetryURL); err != nil || !isPlainHTTPS(u) {
		return "", ReasonAssetURLInvalid
	}
	return telemetryURL, ""
}

// assetRefs returns the IDs in data.relationships.assets.data, at least one.
// A missing, null or blank ID is an error: it must never match an equally
// unidentified resource in included.
func assetRefs(data json.RawMessage) (ids map[string]bool, reason string) {
	node := data
	for _, name := range []string{"relationships", "assets", "data"} {
		var err error
		if node, err = discovery.Field(node, name); err != nil {
			return nil, ReasonAssetMissing
		}
	}
	var refs []json.RawMessage
	if json.Unmarshal(node, &refs) != nil {
		return nil, ReasonInvalidSchema
	}
	ids = map[string]bool{}
	for _, ref := range refs {
		typ, typErr := discovery.StringField(ref, "type")
		id, idErr := discovery.StringField(ref, "id")
		if typErr != nil || idErr != nil || strings.TrimSpace(id) == "" {
			return nil, ReasonInvalidSchema
		}
		if typ == "asset" {
			ids[id] = true
		}
	}
	if len(ids) == 0 {
		return nil, ReasonAssetMissing
	}
	return ids, ""
}

// checkTelemetry requires a complete, non-empty JSON array with at least one
// event from knownEvents. Other events next to it are fine.
func checkTelemetry(raw []byte) (reason string) {
	if !validJSON(raw) {
		return ReasonInvalidJSON
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if token, err := dec.Token(); err != nil || token != json.Delim('[') {
		return ReasonInvalidSchema
	}
	if !dec.More() {
		return ReasonTelemetryEmpty
	}
	for dec.More() {
		var event json.RawMessage
		if dec.Decode(&event) != nil {
			return ReasonInvalidSchema
		}
		if typ, err := discovery.StringField(event, "_T"); err == nil && knownEvents[typ] {
			return ""
		}
	}
	return ReasonNoKnownEvent
}
