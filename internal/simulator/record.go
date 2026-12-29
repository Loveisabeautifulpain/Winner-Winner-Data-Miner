package simulator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
)

// SchemaVersion of envelopes, control records, manifests and reports.
const SchemaVersion = 1

// Envelope is the value of an event record in docs/architecture/streaming.md.
// Path A has no SimulationID, SimulationTime and PlaybackSpeed.
type Envelope struct {
	SchemaVersion  int             `json:"schema_version"`
	SourceType     string          `json:"source_type"`
	Shard          string          `json:"shard"`
	MatchID        string          `json:"match_id"`
	TournamentID   *string         `json:"tournament_id"` // null for steam
	EventIndex     int64           `json:"event_index"`
	EventID        string          `json:"event_id"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
	EventTime      string          `json:"event_time"`
	SimulationID   string          `json:"simulation_id"`
	SimulationTime string          `json:"simulation_time"` // when the event is due
	PlaybackSpeed  float64         `json:"playback_speed"`
	IngestionTime  string          `json:"ingestion_time"` // when it was first handed to the sink
}

// Types of control records, in the order they are sent.
const (
	ControlMatchEnd       = "MatchEnd"
	ControlStreamComplete = "StreamComplete"
)

// Control follows the last acknowledged event of a match. ExpectedCount and
// RejectedCount add up to the number of elements in the telemetry array.
type Control struct {
	SchemaVersion int    `json:"schema_version"`
	ControlType   string `json:"control_type"`
	SimulationID  string `json:"simulation_id"`
	Shard         string `json:"shard"`
	MatchID       string `json:"match_id"`
	Truncated     bool   `json:"truncated"` // LogMatchEnd was not replayed
	ExpectedCount int64  `json:"expected_count"`
	SentCount     int64  `json:"sent_count"`
	RejectedCount int64  `json:"rejected_count"`
	EventIDSHA256 string `json:"event_id_sha256"` // as in Report
}

// Headers are required on every record.
type Headers struct {
	SnapshotID string `json:"snapshot_id"`
	Revision   string `json:"revision"`
}

// Record is what a sink receives. Exactly one of Envelope and Control is set.
type Record struct {
	Key      string // JSON [simulation_id or null,shard,match_id]
	Headers  Headers
	Envelope *Envelope
	Control  *Control
}

// simulationID is empty on path A.
func (r Record) simulationID() string {
	if r.Control != nil {
		return r.Control.SimulationID
	}
	return r.Envelope.SimulationID
}

// Topic is where the record belongs. A replay never enters the topic of path A.
func (r Record) Topic() string {
	if r.simulationID() == "" {
		return TopicIncremental
	}
	return TopicSimulation
}

// Value is the JSON of the envelope or control record. On path A the fields
// about the simulation are null.
func (r Record) Value() ([]byte, error) {
	live := r.simulationID() == ""
	switch {
	case r.Control != nil && live:
		return compact(struct {
			*Control
			SimulationID *string `json:"simulation_id"`
		}{Control: r.Control})
	case r.Control != nil:
		return compact(r.Control)
	case live:
		return compact(struct {
			*Envelope
			SimulationID   *string  `json:"simulation_id"`
			SimulationTime *string  `json:"simulation_time"`
			PlaybackSpeed  *float64 `json:"playback_speed"`
		}{Envelope: r.Envelope})
	}
	return compact(r.Envelope)
}

// Sink delivers records in the order of the calls. Publish returns nil only
// once the record is acknowledged. An error is final and fails the session, so
// a sink that retries does so itself, with the same record.
type Sink interface {
	Publish(ctx context.Context, r Record) error
}

// JSONLSink writes each record as a line {"key","headers","value"}.
type JSONLSink struct{ w io.Writer }

// NewJSONLSink returns a sink for which a finished write is an acknowledgement.
func NewJSONLSink(w io.Writer) *JSONLSink { return &JSONLSink{w} }

// Publish implements Sink.
func (s *JSONLSink) Publish(ctx context.Context, r Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	value, err := r.Value()
	if err != nil {
		return err
	}
	line, err := compact(struct {
		Key     string          `json:"key"`
		Headers Headers         `json:"headers"`
		Value   json.RawMessage `json:"value"`
	}{r.Key, r.Headers, value})
	if err != nil {
		return err
	}
	_, err = s.w.Write(append(line, '\n'))
	return err
}

// compact encodes without HTML escaping, which would rewrite payloads.
func compact(value any) ([]byte, error) {
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, fmt.Errorf("encode record: %w", err)
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}
