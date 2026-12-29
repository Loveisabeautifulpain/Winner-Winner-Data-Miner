package simulator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

// f008 is the fixture of docs/testing/fixtures.md: seconds 30, 0, 30 and null.
const f008 = `[{"_T":"LogMatchEnd","_D":"2026-12-01T00:00:30Z"},` +
	`{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"},` +
	`{"_T":"LogPlayerPosition","_D":"2026-12-01T00:00:30Z"},` +
	`{"_T":"LogPlayerPosition","_D":null}]`

var (
	epoch = time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	steam = Selection{SourceType: SourceSteam, Shard: "steam", MatchID: "m1"}
)

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time { return c.now }

func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d > 0 {
		c.now = c.now.Add(d)
	}
	return nil
}

// memorySink fails at the record with number failAt, counted from 1. Each
// publication takes delay.
type memorySink struct {
	clock   *fakeClock
	delay   time.Duration
	failAt  int
	calls   int
	records []Record
	sentAt  []time.Duration
}

var errSink = errors.New("sink down")

func (s *memorySink) Publish(_ context.Context, r Record) error {
	s.calls++
	if s.calls == s.failAt {
		return errSink
	}
	s.records = append(s.records, r)
	s.sentAt = append(s.sentAt, s.clock.now.Sub(epoch))
	s.clock.now = s.clock.now.Add(s.delay)
	return nil
}

func (s *memorySink) events() (events []*Envelope) {
	for _, r := range s.records {
		if r.Envelope != nil {
			events = append(events, r.Envelope)
		}
	}
	return events
}

func putPair(t *testing.T, dir, shard, matchID, telemetry string) {
	t.Helper()
	store := storage.New(dir)
	if err := store.Prepare(shard); err != nil {
		t.Fatal(err)
	}
	match := []byte(`{"data":{"type":"match","id":"` + matchID + `"}}`)
	m, tel := storage.DigestOf(match), storage.DigestOf([]byte(telemetry))
	err := store.Publish(match, []byte(telemetry), storage.Manifest{
		SchemaVersion: storage.SchemaVersion, Shard: shard, MatchID: matchID, FetchedAt: epoch,
		MatchBytes: m.Bytes, TelemetryBytes: tel.Bytes, MatchSHA256: m.SHA256, TelemetrySHA256: tel.SHA256,
		TelemetryVerification: storage.VerifiedByAssetLink, Status: storage.StatusComplete,
	})
	if err != nil {
		t.Fatal(err)
	}
}

func load(t *testing.T, telemetry string) Input {
	t.Helper()
	dir := t.TempDir()
	putPair(t, dir, "steam", "m1", telemetry)
	in, err := LoadBronze(dir, steam)
	if err != nil {
		t.Fatal(err)
	}
	return in
}

func newSink() *memorySink { return &memorySink{clock: &fakeClock{now: epoch}} }

func play(t *testing.T, in Input, sink *memorySink, speed float64, seed int64) Report {
	t.Helper()
	report, err := Run(context.Background(), in, sink, Options{Speed: speed, Clock: sink.clock, Random: rand.New(rand.NewSource(seed))})
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func indices(events []*Envelope) (list []int64) {
	for _, e := range events {
		list = append(list, e.EventIndex)
	}
	return list
}

func TestF008OrderRejectsAndSchedule(t *testing.T) {
	in := load(t, f008)
	for _, tc := range []struct {
		speed float64
		last  time.Duration
	}{{1, 30 * time.Second}, {5, 6 * time.Second}, {10, 3 * time.Second}, {30, time.Second}} {
		sink := newSink()
		report := play(t, in, sink, tc.speed, 1)
		events := sink.events()
		if got := indices(events); !reflect.DeepEqual(got, []int64{1, 0, 2}) {
			t.Fatalf("%vx: order = %v", tc.speed, got)
		}
		if want := []time.Duration{0, tc.last, tc.last, tc.last, tc.last}; !reflect.DeepEqual(sink.sentAt, want) {
			t.Errorf("%vx: sent at %v, want %v", tc.speed, sink.sentAt, want)
		}
		if want := epoch.Add(tc.last).Format(time.RFC3339Nano); events[2].SimulationTime != want || events[2].IngestionTime != want {
			t.Errorf("%vx: simulation %s, ingestion %s, want %s", tc.speed, events[2].SimulationTime, events[2].IngestionTime, want)
		}
		if want := []Reject{{3, RejectMissingTimestamp}}; !reflect.DeepEqual(report.Rejects, want) {
			t.Errorf("rejects = %v, want %v", report.Rejects, want)
		}
	}
}

func TestScheduleDoesNotAccumulateDelay(t *testing.T) {
	var items []string
	for i := 0; i <= 10; i++ {
		items = append(items, fmt.Sprintf(`{"_T":"X","_D":"2026-12-01T00:00:%02dZ"}`, i))
	}
	sink := newSink()
	sink.delay = 40 * time.Millisecond // less than the 100 ms between events
	play(t, load(t, "["+strings.Join(items, ",")+"]"), sink, 10, 1)
	for i := 0; i <= 10; i++ {
		if want := time.Duration(i) * 100 * time.Millisecond; sink.sentAt[i] != want {
			t.Errorf("event %d sent at %v, want %v", i, sink.sentAt[i], want)
		}
	}

	// A sink that is too slow delays ingestion but not the planned time.
	sink = newSink()
	sink.delay = time.Second
	play(t, load(t, "["+strings.Join(items, ",")+"]"), sink, 10, 1)
	last := sink.events()[10]
	if last.SimulationTime != "2026-12-29T10:00:01Z" || last.IngestionTime != "2026-12-29T10:00:10Z" {
		t.Errorf("simulation %s, ingestion %s", last.SimulationTime, last.IngestionTime)
	}
}

func TestEnvelopeContract(t *testing.T) {
	in := load(t, `[{"_T":"LogMatchEnd", "_D":"2026-12-01T07:00:00.1234567890+07:00","n":1.50,"s":"<&>"}]`)
	sink := newSink()
	report := play(t, in, sink, 5, 1)
	record := sink.records[0]
	raw, err := record.Value()
	if err != nil {
		t.Fatal(err)
	}
	want := `{"schema_version":1,"source_type":"steam","shard":"steam","match_id":"m1","tournament_id":null,` +
		`"event_index":0,"event_id":"[\"steam\",\"m1\",0]","event_type":"LogMatchEnd",` +
		`"payload":{"_T":"LogMatchEnd","_D":"2026-12-01T07:00:00.1234567890+07:00","n":1.50,"s":"<&>"},` +
		`"event_time":"2026-12-01T00:00:00.1234567890Z","simulation_id":"` + report.SimulationID + `",` +
		`"simulation_time":"2026-12-29T10:00:00Z","playback_speed":5,"ingestion_time":"2026-12-29T10:00:00Z"}`
	if string(raw) != want {
		t.Errorf("envelope\n got %s\nwant %s", raw, want)
	}
	if want := `["` + report.SimulationID + `","steam","m1"]`; record.Key != want {
		t.Errorf("key = %s, want %s", record.Key, want)
	}
	match := in.Manifest().Matches[0]
	for _, r := range sink.records {
		if r.Key != record.Key || r.Headers != (Headers{in.Manifest().SnapshotID, match.MatchSHA256 + "." + match.TelemetrySHA256}) {
			t.Errorf("key %s, headers %+v", r.Key, r.Headers)
		}
	}
}

func TestTimelineRejectsAndPrecision(t *testing.T) {
	timeline, err := ParseTimeline([]byte(`[
		{"_T":"b","_D":"2026-12-01T00:00:00.12345678912Z"},
		{"_T":"a","_D":"2026-12-01T00:00:00.12345678911Z"},
		{"_T":"tie","_D":"2026-12-01T00:00:00.1234567891100Z"},
		{"_T":"x"}, {"_T":"x","_D":5}, {"_T":"x","_D":""}, {"_T":"x","_D":"2026-12-01T00:00:00"},
		{"_T":"x","_D":"2026-13-01T00:00:00Z"}, {"_T":"x","_D":"2026-12-01T00:00:00,5Z"},
		null, {"_D":"2026-12-01T00:00:00Z"}]`))
	if err != nil {
		t.Fatal(err)
	}
	var order []int64
	for _, e := range timeline.Events {
		order = append(order, e.Index)
	}
	if want := []int64{1, 2, 0}; !reflect.DeepEqual(order, want) {
		t.Errorf("order = %v, want %v", order, want)
	}
	want := []Reject{
		{3, RejectMissingTimestamp}, {4, RejectInvalidTimestamp}, {5, RejectInvalidTimestamp}, {6, RejectInvalidTimestamp},
		{7, RejectInvalidTimestamp}, {8, RejectInvalidTimestamp}, {9, RejectNotObject}, {10, RejectMissingType},
	}
	if !reflect.DeepEqual(timeline.Rejects, want) {
		t.Errorf("rejects = %v, want %v", timeline.Rejects, want)
	}
	for _, bad := range []string{``, `null`, `[]`, `{}`, `[{}`, "[\"\xff\"]"} {
		if _, err := ParseTimeline([]byte(bad)); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

// seededTelemetry has many ties and is the same for the same seed.
func seededTelemetry(seed int64) (telemetry string, seconds []int) {
	random := rand.New(rand.NewSource(seed))
	var items []string
	for i := 0; i < 200; i++ {
		second := random.Intn(60)
		seconds = append(seconds, second)
		items = append(items, fmt.Sprintf(`{"_T":"LogPlayerPosition","_D":"2026-12-01T00:00:%02dZ","i":%d}`, second, i))
	}
	return "[" + strings.Join(items, ",") + "]", seconds
}

func TestTwoRunsDifferOnlyInSession(t *testing.T) {
	telemetry, seconds := seededTelemetry(8)
	in := load(t, telemetry)
	want := make([]int64, len(seconds))
	for i := range want {
		want[i] = int64(i)
	}
	sort.Slice(want, func(i, j int) bool {
		a, b := want[i], want[j]
		return seconds[a] < seconds[b] || seconds[a] == seconds[b] && a < b
	})

	first, second, again := newSink(), newSink(), newSink()
	r1, r2, r3 := play(t, in, first, 30, 1), play(t, in, second, 30, 2), play(t, in, again, 30, 1)
	if !reflect.DeepEqual(indices(first.events()), want) || !reflect.DeepEqual(indices(second.events()), want) {
		t.Error("the runs did not replay the same order")
	}
	if r1.SimulationID == r2.SimulationID || r1.EventIDSHA256 != r2.EventIDSHA256 || r1.SnapshotID != r2.SnapshotID {
		t.Errorf("reports %+v and %+v", r1, r2)
	}
	if !reflect.DeepEqual(r1, r3) || !reflect.DeepEqual(first.records, again.records) {
		t.Error("the same seed and clock gave another session")
	}

	uuid := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	ids := map[string]bool{}
	for i := 0; i < 2; i++ { // the default source of IDs
		sink := newSink()
		report, err := Run(context.Background(), in, sink, Options{Speed: 1, Clock: sink.clock})
		if err != nil || !uuid.MatchString(report.SimulationID) {
			t.Fatalf("ID %q, err %v", report.SimulationID, err)
		}
		ids[report.SimulationID] = true
	}
	if len(ids) != 2 {
		t.Error("two sessions share an ID")
	}
}

func TestReportReconciles(t *testing.T) {
	sink := newSink()
	report := play(t, load(t, f008), sink, 5, 1)
	if report.Status != StatusComplete || report.InputCount != 4 || report.ExpectedCount != 3 || report.SentCount != 3 ||
		report.RejectedCount != 1 || report.Truncated || report.FailedEventIndex != nil {
		t.Errorf("report = %+v", report)
	}
	if report.ElapsedSeconds != 6 || report.EventsPerSec == nil || *report.EventsPerSec != 0.5 {
		t.Errorf("elapsed %v, throughput %v", report.ElapsedSeconds, report.EventsPerSec)
	}
	sum := sha256.Sum256([]byte(`["steam","m1",1]` + "\n" + `["steam","m1",0]` + "\n" + `["steam","m1",2]` + "\n"))
	digest := hex.EncodeToString(sum[:])
	if report.EventIDSHA256 != digest {
		t.Errorf("digest = %s, want %s", report.EventIDSHA256, digest)
	}
	if len(sink.records) != 5 {
		t.Fatalf("%d records, want 5", len(sink.records))
	}
	for i, kind := range []string{ControlMatchEnd, ControlStreamComplete} {
		want := Control{
			SchemaVersion: 1, ControlType: kind, SimulationID: report.SimulationID, Shard: "steam", MatchID: "m1",
			ExpectedCount: 3, SentCount: 3, RejectedCount: 1, EventIDSHA256: digest,
		}
		if got := sink.records[3+i].Control; got == nil || *got != want {
			t.Errorf("control %d = %+v, want %+v", i, got, want)
		}
	}
}

func TestMissingEndAndNothingToSend(t *testing.T) {
	sink := newSink()
	report := play(t, load(t, `[{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"}]`), sink, 1, 1)
	if !report.Truncated || report.Status != StatusComplete || !sink.records[1].Control.Truncated || report.EventsPerSec != nil {
		t.Errorf("report = %+v", report)
	}
	sink = newSink()
	report = play(t, load(t, `[{"_T":"LogMatchEnd"}]`), sink, 1, 1)
	if report.SentCount != 0 || report.RejectedCount != 1 || !report.Truncated || len(sink.records) != 2 {
		t.Errorf("report = %+v, %d records", report, len(sink.records))
	}
}

func TestSinkFailure(t *testing.T) {
	in := load(t, f008)
	index := func(i int64) *int64 { return &i }
	for _, tc := range []struct {
		failAt   int
		sent     int64
		failed   *int64
		controls []string
	}{
		{1, 0, index(1), []string{}},
		{2, 1, index(0), []string{}},
		{4, 3, nil, []string{}},
		{5, 3, nil, []string{ControlMatchEnd}},
	} {
		sink := newSink()
		sink.failAt = tc.failAt
		report, err := Run(context.Background(), in, sink, Options{Speed: 10, Clock: sink.clock})
		if !errors.Is(err, errSink) || report.Status != StatusFailed || report.Reason != ReasonSink {
			t.Errorf("fail at %d: status %s, reason %s, err %v", tc.failAt, report.Status, report.Reason, err)
		}
		if report.SentCount != tc.sent || !reflect.DeepEqual(report.FailedEventIndex, tc.failed) || !reflect.DeepEqual(report.ControlsSent, tc.controls) {
			t.Errorf("fail at %d: report = %+v", tc.failAt, report)
		}
		if sink.calls != tc.failAt {
			t.Errorf("fail at %d: %d calls", tc.failAt, sink.calls)
		}
	}
}

func TestCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	sink := newSink()
	report, err := Run(ctx, load(t, f008), sink, Options{Speed: 1, Clock: sink.clock})
	if !errors.Is(err, context.Canceled) || report.Status != StatusFailed || report.Reason != ReasonCanceled || sink.calls != 0 {
		t.Errorf("report = %+v, err = %v, calls = %d", report, err, sink.calls)
	}
}

func TestRunRefusesBadArguments(t *testing.T) {
	in := load(t, f008)
	for _, speed := range []float64{0, -1, math.NaN(), math.Inf(1), 1e-300} {
		sink := newSink()
		if report, err := Run(context.Background(), in, sink, Options{Speed: speed, Clock: sink.clock}); err == nil || report.Status != "" || sink.calls != 0 {
			t.Errorf("speed %v: report = %+v, err = %v", speed, report, err)
		}
	}
	if _, err := Run(context.Background(), Input{}, newSink(), Options{Speed: 1}); err == nil {
		t.Error("a zero input was accepted")
	}
	if _, err := Run(context.Background(), in, nil, Options{Speed: 1}); err == nil {
		t.Error("a nil sink was accepted")
	}
}

func TestJSONLSink(t *testing.T) {
	var buf bytes.Buffer
	clock := &fakeClock{now: epoch}
	if _, err := Run(context.Background(), load(t, f008), NewJSONLSink(&buf), Options{Speed: 30, Clock: clock}); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != 5 {
		t.Fatalf("%d lines, want 5", len(lines))
	}
	var last struct {
		Key     string
		Headers Headers
		Value   Control
	}
	if err := json.Unmarshal([]byte(lines[4]), &last); err != nil || last.Key == "" || last.Headers.Revision == "" || last.Value.ControlType != ControlStreamComplete {
		t.Errorf("last line = %+v, err = %v", last, err)
	}
}

func digests(t *testing.T, root string) map[string]string {
	t.Helper()
	found := map[string]string{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		raw, err := os.ReadFile(path)
		found[path] = storage.DigestOf(raw).SHA256
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

func TestBronzeIsVerifiedAndUnchanged(t *testing.T) {
	dir := t.TempDir()
	putPair(t, dir, "steam", "m1", f008)
	before := digests(t, dir)
	in, err := LoadBronze(dir, steam)
	if err != nil {
		t.Fatal(err)
	}
	play(t, in, newSink(), 5, 1)
	if !reflect.DeepEqual(digests(t, dir), before) {
		t.Error("the data root changed")
	}
	store := storage.New(dir)
	for _, kind := range []string{storage.Telemetry, storage.Matches, storage.Manifests} {
		path := store.Path(kind, "steam", "m1")
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("[]"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadBronze(dir, steam); err == nil {
			t.Errorf("a damaged file in %s was accepted", kind)
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSelectionValidate(t *testing.T) {
	if err := steam.Validate(); err != nil {
		t.Error(err)
	}
	for _, sel := range []Selection{
		{},
		{SourceType: "ranked", Shard: "steam", MatchID: "m1"},
		{SourceType: SourceSteam, Shard: "tournament", MatchID: "m1"},
		{SourceType: SourceSteam, Shard: "steam", MatchID: "../m1"},
		{SourceType: SourceSteam, Shard: "steam", MatchID: "m1", TournamentID: "t1"},
		{SourceType: SourceTournament, Shard: "steam", MatchID: "m1", TournamentID: "t1", SourcesSnapshotID: "r1"},
		{SourceType: SourceTournament, Shard: "tournament", MatchID: "m1", SourcesSnapshotID: "r1"},
		{SourceType: SourceTournament, Shard: "tournament", MatchID: "m1", TournamentID: "t1"},
	} {
		if sel.Validate() == nil {
			t.Errorf("%+v was accepted", sel)
		}
	}
}

// CR-008-01: several runs may discover the same match of one tournament.
func TestTournamentDiscoveredByTwoRuns(t *testing.T) {
	type link struct{ tournamentID, runID, matchID string }
	sel := Selection{SourceType: SourceTournament, Shard: "tournament", MatchID: "m1", TournamentID: "t1", SourcesSnapshotID: "s1"}
	both := []link{{"t1", "r1", "m1"}, {"t1", "r2", "m1"}}
	snapshots := map[string]bool{}
	for _, tc := range []struct {
		name    string
		sources []link // lines of sources.jsonl, all about m1
		details []link
		ok      bool
	}{
		{"same tournament", both, both, true},
		{"lines reversed", []link{both[1], both[0]}, both, true},
		{"second line has another owner", []link{both[0], {"t2", "r2", "m1"}}, []link{both[0], {"t2", "r2", "m1"}}, false},
		{"another owner in the second run", both, []link{both[0], both[1], {"t2", "r2", "m1"}}, false},
		{"second detail is missing", both, both[:1], false},
		{"second detail is about another match", both, []link{both[0], {"t1", "r2", "m2"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			putPair(t, dir, "tournament", "m1", f008)
			store := storage.New(dir)
			for _, d := range tc.details {
				raw := []byte(`{"data":{"type":"tournament","id":"` + d.tournamentID + `","relationships":{"matches":{"data":[{"type":"match","id":"` + d.matchID + `"}]}}}}`)
				keys := []storage.MatchKey{{Shard: "tournament", MatchID: d.matchID}}
				if err := store.SaveDetail(d.tournamentID, d.runID, "mock", raw, epoch, keys); err != nil {
					t.Fatal(err)
				}
			}
			manifest, err := store.Read(storage.Manifests, "tournament", "m1")
			if err != nil {
				t.Fatal(err)
			}
			var sources bytes.Buffer
			for _, s := range tc.sources {
				if err := json.NewEncoder(&sources).Encode(map[string]any{
					"shard": "tournament", "match_id": "m1", "run_id": s.runID, "discovery_method": "tournament", "source_type": "tournament",
					"tournament_id": s.tournamentID, "manifest_sha256": storage.DigestOf(manifest).SHA256,
					"tournament_path": storage.DetailPath(s.tournamentID, s.runID),
				}); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.SaveSources("s1", sources.Bytes()); err != nil {
				t.Fatal(err)
			}
			in, err := LoadBronze(dir, sel)
			if (err == nil) != tc.ok {
				t.Fatalf("err = %v, want ok = %v", err, tc.ok)
			}
			if !tc.ok {
				return
			}
			if got := in.Manifest().Matches[0].TournamentPath; got == nil || *got != storage.DetailPath("t1", "r1") {
				t.Errorf("tournament_path = %v, want the detail of r1", got)
			}
			snapshots[in.Manifest().SnapshotID] = true
			sink := newSink()
			play(t, in, sink, 30, 1)
			if got := indices(sink.events()); !reflect.DeepEqual(got, []int64{1, 0, 2}) {
				t.Errorf("order = %v, want one sequence", got)
			}
		})
	}
	if len(snapshots) != 1 {
		t.Errorf("the order of the lines changed the snapshot ID: %v", snapshots)
	}
}

func TestTournamentNeedsEvidence(t *testing.T) {
	sel := Selection{SourceType: SourceTournament, Shard: "tournament", MatchID: "m1", TournamentID: "t1", SourcesSnapshotID: "r1"}
	detail := func(tournamentID, matchID string) []byte {
		return []byte(`{"data":{"type":"tournament","id":"` + tournamentID + `","relationships":{"matches":{"data":[{"type":"match","id":"` + matchID + `"}]}}}}`)
	}
	// line builds a sources.jsonl line; a nil owner is a link without tournament.
	line := func(owner any, manifestSHA256 string) string {
		raw, err := json.Marshal(map[string]any{
			"shard": "tournament", "match_id": "m1", "run_id": "r1", "discovery_method": "tournament", "source_type": "tournament",
			"tournament_id": owner, "manifest_sha256": manifestSHA256, "tournament_path": storage.DetailPath("t1", "r1"),
		})
		if err != nil {
			t.Fatal(err)
		}
		return string(raw) + "\n"
	}
	for _, tc := range []struct {
		name    string
		sources func(manifestSHA256 string) string
		details map[string]string // tournament ID to the match it refers to
		ok      bool
	}{
		{"proven", func(sha string) string { return line("t1", sha) }, map[string]string{"t1": "m1", "t2": "m2"}, true},
		{"no line", func(string) string { return "" }, map[string]string{"t1": "m1"}, false},
		{"no owner", func(sha string) string { return line(nil, sha) }, map[string]string{"t1": "m1"}, false},
		{"other owner", func(sha string) string { return line("t2", sha) }, map[string]string{"t1": "m1"}, false},
		{"other revision", func(string) string { return line("t1", "00") }, map[string]string{"t1": "m1"}, false},
		{"no detail", func(sha string) string { return line("t1", sha) }, nil, false},
		{"other match", func(sha string) string { return line("t1", sha) }, map[string]string{"t1": "m2"}, false},
		{"two owners", func(sha string) string { return line("t1", sha) }, map[string]string{"t1": "m1", "t2": "m1"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			putPair(t, dir, "tournament", "m1", f008)
			store := storage.New(dir)
			for tournamentID, matchID := range tc.details {
				keys := []storage.MatchKey{{Shard: "tournament", MatchID: matchID}}
				if err := store.SaveDetail(tournamentID, "r1", "mock", detail(tournamentID, matchID), epoch, keys); err != nil {
					t.Fatal(err)
				}
			}
			manifest, err := store.Read(storage.Manifests, "tournament", "m1")
			if err != nil {
				t.Fatal(err)
			}
			if err := store.SaveSources("r1", []byte(tc.sources(storage.DigestOf(manifest).SHA256))); err != nil {
				t.Fatal(err)
			}
			in, err := LoadBronze(dir, sel)
			if (err == nil) != tc.ok {
				t.Fatalf("err = %v, want ok = %v", err, tc.ok)
			}
			if !tc.ok {
				return
			}
			sink := newSink()
			play(t, in, sink, 30, 1)
			e := sink.events()[0]
			if e.SourceType != "tournament" || e.TournamentID == nil || *e.TournamentID != "t1" || e.EventID != `["tournament","m1",1]` {
				t.Errorf("envelope = %+v", e)
			}
		})
	}
}
