// Package simulator replays the stored telemetry of one match through a sink,
// at a multiple of its original pace. It reads Bronze and never writes to it.
package simulator

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/limiter"
)

// Values of Report.Status and Report.Reason.
const (
	StatusComplete = "complete"
	StatusFailed   = "failed"

	ReasonSink     = "sink_error"
	ReasonCanceled = "canceled"
)

// Options configures Run.
type Options struct {
	Speed  float64       // finite and positive, e.g. 1, 5, 10 or 30
	Clock  limiter.Clock // nil means the system clock
	Random io.Reader     // source of the simulation ID; nil means crypto/rand

	// QueueSize limits the events that wait for an acknowledgement. The source is
	// not read further while the queue is full. 0 sends without a queue. With a
	// queue the sink is called from another goroutine, still one call at a time.
	QueueSize int
}

// Report is the outcome of a session. InputCount is ExpectedCount plus
// RejectedCount, and a complete session has SentCount equal to ExpectedCount.
type Report struct {
	SchemaVersion int     `json:"schema_version"`
	SimulationID  string  `json:"simulation_id"`
	SnapshotID    string  `json:"snapshot_id"`
	Revision      string  `json:"revision"`
	SourceType    string  `json:"source_type"`
	Shard         string  `json:"shard"`
	MatchID       string  `json:"match_id"`
	TournamentID  *string `json:"tournament_id"`
	PlaybackSpeed float64 `json:"playback_speed"`

	Status string `json:"status"`
	Reason string `json:"reason"` // empty if complete
	// FailedEventIndex is the source index of the first event without an
	// acknowledgement. It is null if all events have one.
	FailedEventIndex *int64 `json:"failed_event_index"`

	InputCount    int64    `json:"input_count"`
	ExpectedCount int64    `json:"expected_count"`
	SentCount     int64    `json:"sent_count"` // acknowledged events, without control records
	RejectedCount int64    `json:"rejected_count"`
	Rejects       []Reject `json:"rejects"`
	Truncated     bool     `json:"truncated"`     // LogMatchEnd is not among the expected events
	ControlsSent  []string `json:"controls_sent"` // acknowledged control types
	// EventIDSHA256 covers the event_id of each acknowledged event followed by a
	// newline, in the order sent.
	EventIDSHA256 string `json:"event_id_sha256"`

	StartedAt      time.Time `json:"started_at"`
	EndedAt        time.Time `json:"ended_at"`
	ElapsedSeconds float64   `json:"elapsed_seconds"`
	EventsPerSec   *float64  `json:"events_per_second"` // SentCount / ElapsedSeconds, null if no time passed

	MaxQueued int `json:"max_queued,omitempty"` // most events in the queue at once
}

// ValidateSpeed reports whether speed is a usable playback speed.
func ValidateSpeed(speed float64) error {
	if !(speed > 0) || math.IsInf(speed, 1) {
		return errors.New("speed must be a finite positive number")
	}
	return nil
}

// Run replays in once. Each event is due at start + (its time - first time) /
// speed, counted from the start of the session so that delays do not add up.
// After the last acknowledgement it sends MatchEnd and StreamComplete.
//
// Bad arguments return a zero Report. When the sink fails or ctx ends, the
// Report has StatusFailed, nothing more is sent and err holds the cause.
func Run(ctx context.Context, in Input, sink Sink, opts Options) (Report, error) {
	if err := ValidateSpeed(opts.Speed); err != nil {
		return Report{}, err
	}
	if events := in.timeline.Events; len(events) > 0 {
		// The last event is due last, so the others fit if it does.
		if _, ok := offset(events[0], events[len(events)-1], opts.Speed); !ok {
			return Report{}, errors.New("the timeline is too long for this speed")
		}
	}
	random := opts.Random
	if random == nil {
		random = rand.Reader
	}
	simulationID, err := newUUID(random)
	if err != nil {
		return Report{}, fmt.Errorf("create simulation ID: %w", err)
	}
	return publish(ctx, in, sink, opts, simulationID)
}

// PublishNew sends a new pair on path A: every event at once, in the order of
// Run, followed by the same control records. Records and Report have no
// simulation ID, simulation time or speed. opts.Speed and opts.Random are not
// used. Errors are those of Run.
func PublishNew(ctx context.Context, in Input, sink Sink, opts Options) (Report, error) {
	opts.Speed = 0
	return publish(ctx, in, sink, opts, "")
}

// publish sends a session of path B, or of path A if simulationID is empty.
func publish(ctx context.Context, in Input, sink Sink, opts Options, simulationID string) (Report, error) {
	if len(in.manifest.Matches) != 1 {
		return Report{}, errors.New("input was not created by LoadBronze")
	}
	if sink == nil {
		return Report{}, errors.New("sink is nil")
	}
	if opts.QueueSize < 0 {
		return Report{}, errors.New("queue size must not be negative")
	}
	events, rejects := in.timeline.Events, in.timeline.Rejects
	clock := opts.Clock
	if clock == nil {
		clock = limiter.System{}
	}

	match := in.manifest.Matches[0]
	s := session{
		sink: sink, clock: clock, match: match, queueSize: opts.QueueSize,
		start:   clock.Now(), // keeps the monotonic reading
		headers: Headers{SnapshotID: in.manifest.SnapshotID, Revision: match.Revision()},
		ids:     sha256.New(),
	}
	var keyID any // null on path A
	if simulationID != "" {
		keyID = simulationID
	}
	var err error
	s.key, err = jsonArray(keyID, match.Shard, match.MatchID)
	if err != nil {
		return Report{}, err
	}
	s.report = Report{
		SchemaVersion: SchemaVersion, SimulationID: simulationID,
		SnapshotID: s.headers.SnapshotID, Revision: s.headers.Revision,
		SourceType: match.SourceType, Shard: match.Shard, MatchID: match.MatchID, TournamentID: match.TournamentID,
		PlaybackSpeed: opts.Speed, Status: StatusComplete,
		InputCount: int64(len(events) + len(rejects)), ExpectedCount: int64(len(events)), RejectedCount: int64(len(rejects)),
		Rejects: append([]Reject{}, rejects...), Truncated: !in.timeline.HasEnd, ControlsSent: []string{},
		StartedAt: s.start.UTC(),
	}

	err = s.play(ctx, events)
	report := &s.report
	if err != nil {
		report.Status, report.Reason = StatusFailed, ReasonSink
		if ctx.Err() != nil {
			report.Reason = ReasonCanceled
		}
	}
	end := clock.Now()
	report.EndedAt = end.UTC()
	report.EventIDSHA256 = s.digest()
	report.ElapsedSeconds = end.Sub(s.start).Seconds()
	if report.ElapsedSeconds > 0 {
		rate := float64(report.SentCount) / report.ElapsedSeconds
		report.EventsPerSec = &rate
	}
	return *report, err
}

type session struct {
	sink    Sink
	clock   limiter.Clock
	match   ManifestMatch
	start   time.Time
	key     string
	headers Headers
	ids     hash.Hash // of acknowledged event IDs
	report  Report

	queueSize int
}

func (s *session) play(ctx context.Context, events []Event) error {
	send := s.sendEvents
	if s.queueSize > 0 {
		send = s.sendQueued
	}
	if err := send(ctx, events); err != nil {
		// Acknowledgements come in order, so this is the first without one.
		index := events[s.report.SentCount].Index
		s.report.FailedEventIndex = &index
		return fmt.Errorf("event %d: %w", index, err)
	}
	for _, kind := range []string{ControlMatchEnd, ControlStreamComplete} {
		err := s.sink.Publish(ctx, Record{Key: s.key, Headers: s.headers, Control: &Control{
			SchemaVersion: SchemaVersion, ControlType: kind,
			SimulationID: s.report.SimulationID, Shard: s.match.Shard, MatchID: s.match.MatchID,
			Truncated:     s.report.Truncated,
			ExpectedCount: s.report.ExpectedCount, SentCount: s.report.SentCount, RejectedCount: s.report.RejectedCount,
			EventIDSHA256: s.digest(),
		}})
		if err != nil {
			return fmt.Errorf("control %s: %w", kind, err)
		}
		s.report.ControlsSent = append(s.report.ControlsSent, kind)
	}
	return nil
}

// sendEvents publishes one event after the other.
func (s *session) sendEvents(ctx context.Context, events []Event) error {
	for _, event := range events {
		record, err := s.next(ctx, events[0], event)
		if err != nil {
			return err
		}
		if err := s.sink.Publish(ctx, record); err != nil {
			return err
		}
		s.acknowledge(record)
	}
	return nil
}

// sendQueued reads events into a queue of limited size while another goroutine
// publishes them in order. It returns after that goroutine has ended.
func (s *session) sendQueued(ctx context.Context, events []Event) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	slots := make(chan struct{}, s.queueSize) // one for each event without an acknowledgement
	queue := make(chan Record, s.queueSize)   // never blocks, a slot is taken first
	done := make(chan error, 1)
	go func() {
		var err error
		for record := range queue {
			if err != nil {
				continue // drop what follows a failure
			}
			if err = s.sink.Publish(ctx, record); err != nil {
				cancel()
				continue
			}
			s.acknowledge(record)
			<-slots
		}
		done <- err
	}()
	maxQueued := 0
	read := func() error {
		for _, event := range events {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			maxQueued = max(maxQueued, len(slots))
			record, err := s.next(ctx, events[0], event)
			if err != nil {
				return err
			}
			queue <- record
		}
		return nil
	}
	readErr := read()
	close(queue)
	err := <-done
	s.report.MaxQueued = maxQueued
	if err != nil {
		return err
	}
	return readErr
}

// next waits until the event is due and returns its record.
func (s *session) next(ctx context.Context, first, event Event) (Record, error) {
	envelope := &Envelope{
		SchemaVersion: SchemaVersion, SourceType: s.match.SourceType,
		Shard: s.match.Shard, MatchID: s.match.MatchID, TournamentID: s.match.TournamentID,
		EventIndex: event.Index, EventType: event.Type, Payload: event.Payload, EventTime: event.Time,
		SimulationID: s.report.SimulationID, PlaybackSpeed: s.report.PlaybackSpeed,
	}
	var wait time.Duration // none on path A
	if s.report.SimulationID != "" {
		delay, _ := offset(first, event, s.report.PlaybackSpeed) // checked by Run
		due := s.start.Add(delay)
		envelope.SimulationTime = stamp(due)
		wait = due.Sub(s.clock.Now())
	}
	if err := s.clock.Sleep(ctx, wait); err != nil {
		return Record{}, err
	}
	var err error
	envelope.EventID, err = jsonArray(s.match.Shard, s.match.MatchID, event.Index)
	if err != nil {
		return Record{}, err
	}
	envelope.IngestionTime = stamp(s.clock.Now())
	return Record{Key: s.key, Headers: s.headers, Envelope: envelope}, nil
}

func (s *session) acknowledge(record Record) {
	s.report.SentCount++
	io.WriteString(s.ids, record.Envelope.EventID+"\n") // a hash never fails
}

func (s *session) digest() string { return hex.EncodeToString(s.ids.Sum(nil)) }

// offset is how long after first an event is due. ok is false if that does not
// fit in a time.Duration.
func offset(first, event Event, speed float64) (d time.Duration, ok bool) {
	gap := event.at.Sub(first.at) // saturates
	scaled := math.Round(float64(gap) / speed)
	if gap == math.MaxInt64 || scaled >= math.MaxInt64 {
		return 0, false
	}
	return time.Duration(scaled), true
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func jsonArray(items ...any) (string, error) {
	raw, err := compact(items)
	return string(raw), err
}

// newUUID returns a version 4 UUID.
func newUUID(random io.Reader) (string, error) {
	var b [16]byte
	if _, err := io.ReadFull(random, b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:]), nil
}
