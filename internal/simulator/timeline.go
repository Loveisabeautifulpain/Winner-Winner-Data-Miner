package simulator

import (
	"encoding/json"
	"errors"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// Reasons why a telemetry element is not replayed, as in pipelines/normalize.
const (
	RejectNotObject        = "not_an_object"
	RejectMissingType      = "missing_event_type"
	RejectMissingTimestamp = "missing_timestamp"
	RejectInvalidTimestamp = "invalid_timestamp"
)

const matchEndEvent = "LogMatchEnd"

// Event is one replayable element of a telemetry array.
type Event struct {
	Index   int64           // zero-based position in the source array
	Type    string          // _T
	Time    string          // _D in UTC with every fractional digit of the source
	Payload json.RawMessage // the source object

	at     time.Time // truncated to nanoseconds
	digits string    // fraction of a second without trailing zeros
}

// Reject is an element that cannot be placed on the timeline.
type Reject struct {
	Index  int64  `json:"event_index"`
	Reason string `json:"reason"`
}

// Timeline is a telemetry array in replay order. Every element is either in
// Events or in Rejects.
type Timeline struct {
	Events  []Event  // by event time, then by index
	Rejects []Reject // by index
	HasEnd  bool     // Events contains LogMatchEnd
}

// ParseTimeline indexes the elements of a telemetry array and then sorts them.
// Errors never quote the telemetry.
func ParseTimeline(telemetry []byte) (Timeline, error) {
	var elements []json.RawMessage
	if !utf8.Valid(telemetry) || json.Unmarshal(telemetry, &elements) != nil {
		return Timeline{}, errors.New("telemetry is not a JSON array")
	}
	if len(elements) == 0 {
		return Timeline{}, errors.New("telemetry has no events")
	}
	timeline := Timeline{Rejects: []Reject{}}
	for i, raw := range elements {
		event, reason := parseEvent(raw)
		if reason != "" {
			timeline.Rejects = append(timeline.Rejects, Reject{int64(i), reason})
			continue
		}
		event.Index = int64(i)
		timeline.Events = append(timeline.Events, event)
		timeline.HasEnd = timeline.HasEnd || event.Type == matchEndEvent
	}
	events := timeline.Events
	sort.SliceStable(events, func(i, j int) bool { // stable: ties stay in index order
		a, b := events[i], events[j]
		if a.at.Unix() != b.at.Unix() {
			return a.at.Unix() < b.at.Unix()
		}
		return a.digits < b.digits
	})
	return timeline, nil
}

func parseEvent(raw json.RawMessage) (event Event, reason string) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return Event{}, RejectNotObject
	}
	event.Payload = raw
	if json.Unmarshal(fields["_T"], &event.Type) != nil || strings.TrimSpace(event.Type) == "" {
		return Event{}, RejectMissingType
	}
	source := fields["_D"]
	if source == nil || string(source) == "null" {
		return Event{}, RejectMissingTimestamp
	}
	var text string
	if json.Unmarshal(source, &text) != nil || !event.setTime(text) {
		return Event{}, RejectInvalidTimestamp
	}
	return event, ""
}

// time.Parse alone would accept a comma or a one-digit hour.
var timestamp = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$`)

func (e *Event) setTime(text string) bool {
	parts := timestamp.FindStringSubmatch(text)
	if parts == nil {
		return false
	}
	whole, err := time.Parse(time.RFC3339, parts[1]+parts[3])
	whole = whole.UTC()
	if err != nil || whole.Year() < 1 || whole.Year() > 9999 {
		return false
	}
	fraction := parts[2]
	e.Time = whole.Format("2006-01-02T15:04:05")
	if fraction != "" {
		e.Time += "." + fraction
	}
	e.Time += "Z"
	e.digits = strings.TrimRight(fraction, "0")
	nanos := 0
	for _, digit := range (fraction + "000000000")[:9] {
		nanos = nanos*10 + int(digit-'0')
	}
	e.at = whole.Add(time.Duration(nanos))
	return true
}
