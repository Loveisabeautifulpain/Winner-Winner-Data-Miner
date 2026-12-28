package tournament

import (
	"io"
	"net/http"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
)

// Steps of the capability matrix, in order.
const (
	StepListing       = "listing"
	StepDetail        = "detail"
	StepRelationships = "relationships"
	StepMatchIDs      = "match_ids"
	StepMatch         = "match"
	StepAsset         = "asset"
	StepTelemetry     = "telemetry"
	StepRetention     = "retention"
	StepPermission    = "permission"
	StepQuota         = "quota"
	StepSchema        = "schema"
	StepMetadata      = "metadata"
)

var allSteps = []string{
	StepListing, StepDetail, StepRelationships, StepMatchIDs, StepMatch, StepAsset,
	StepTelemetry, StepRetention, StepPermission, StepQuota, StepSchema, StepMetadata,
}

// Conclusions about a step. They hold only for the evidence of the row.
const (
	Observed    = "observed"
	Unsupported = "unsupported"
	Unknown     = "unknown"
)

// Evidence of a row. Live evidence covers one match of one tournament only.
const (
	EvidenceMock   = "mock"
	EvidenceLive   = "live"
	EvidenceNotRun = "not_run"
	// EvidenceUnverified means that stored data was used whose origin, mock or
	// live, is unknown or contradictory.
	EvidenceUnverified = "unverified"
)

// ScopeOneMatch is the Matrix.Scope of RunLive and its reruns, whatever the
// evidence: the first match of one selected tournament.
const ScopeOneMatch = "one_match"

// Values of Matrix.LiveVerification. No value claims more than the one sample
// that RunLive selected.
const (
	LiveNotRun           = "NOT_RUN"
	LiveSampleComplete   = "SAMPLE_COMPLETE"
	LiveSampleIncomplete = "SAMPLE_INCOMPLETE"
)

// Reasons used next to those of package pubg and "http_<code>".
const (
	ReasonLiveDisabled    = "live_disabled"
	ReasonNotReached      = "not_reached"
	ReasonNotTried        = "not_tried_after_rate_limit"
	ReasonRouteUnverified = "route_unverified"
	ReasonFieldMissing    = "field_missing"
	ReasonEmpty           = "empty"
	ReasonNotListed       = "not_listed" // the selected tournament
	ReasonConflict        = "tournament_conflict"
	ReasonReusedSnapshot  = "reused_snapshot"
	ReasonNeedsLive       = "needs_live_samples"
	// The stored listing, detail or match link is missing or inconsistent.
	ReasonEvidenceUnproven = "evidence_unproven"
)

// Row is what is known about one step. It holds only counts, field names and
// fixed codes: never an ID, a URL, a header or response text.
type Row struct {
	Step       string    `json:"step"`
	Evidence   string    `json:"evidence"`
	ObservedAt time.Time `json:"observed_at"`
	Scope      string    `json:"scope"`
	// Requests counts GETs sent, retries included. HTTPStatus counts their
	// answers by status code, or "no_response".
	Requests   int            `json:"requests"`
	HTTPStatus map[string]int `json:"http_status"`
	// Attempted and Succeeded count items such as tournaments or matches.
	// Reused items were verified on disk and needed no GET. They are not counted
	// in Attempted.
	Attempted     int            `json:"attempted"`
	Succeeded     int            `json:"succeeded"`
	Reused        int            `json:"reused"`
	MissingFields []string       `json:"missing_fields"`
	Reasons       map[string]int `json:"reasons"`
	Conclusion    string         `json:"conclusion"`
}

func (r *Row) ok() {
	r.Attempted++
	r.Succeeded++
}

func (r *Row) fail(reason string) {
	r.Attempted++
	r.Reasons[reason]++
}

func (r *Row) missing(field string) {
	if !slices.Contains(r.MissingFields, field) {
		r.MissingFields = append(r.MissingFields, field)
	}
}

// conclude leaves anything short of a success unknown. Only an answer that the
// route itself is gone counts as unsupported: one lost tournament or an old
// match does not, and neither does 401 or 429.
func (r *Row) conclude() {
	gone := r.Reasons["http_404"] + r.Reasons["http_410"]
	enough := r.Step == StepListing && gone > 0 || r.Step == StepDetail && gone > 1
	switch {
	case r.Succeeded+r.Reused > 0:
		r.Conclusion = Observed
	case enough && gone == r.Attempted:
		r.Conclusion = Unsupported
	default:
		r.Conclusion = Unknown
	}
}

// Matrix is runs/{run_id}/capability.json. It always has a row for every step.
type Matrix struct {
	SchemaVersion    int       `json:"schema_version"`
	RunID            string    `json:"run_id"`
	GeneratedAt      time.Time `json:"generated_at"`
	LiveVerification string    `json:"live_verification"` // "NOT_RUN" except after RunLive on the real network
	Scope            string    `json:"scope,omitempty"`   // ScopeOneMatch, or empty for all listed tournaments
	Steps            []Row     `json:"steps"`
}

// MatrixPath is where Run and Rerun write the matrix.
func MatrixPath(dataDir, runID string) string {
	return filepath.Join(dataDir, "runs", runID, "capability.json")
}

func newMatrix(runID, evidence string) Matrix {
	m := Matrix{SchemaVersion: 1, RunID: runID, LiveVerification: LiveNotRun}
	for _, step := range allSteps {
		m.Steps = append(m.Steps, Row{
			Step: step, Evidence: evidence, HTTPStatus: map[string]int{},
			MissingFields: []string{}, Reasons: map[string]int{}, Conclusion: Unknown,
		})
	}
	return m
}

// Row returns the row of a step, or nil if there is no such step.
func (m *Matrix) Row(step string) *Row {
	for i := range m.Steps {
		if m.Steps[i].Step == step {
			return &m.Steps[i]
		}
	}
	return nil
}

// complete reports whether every item of every data step was good.
func (m *Matrix) complete() bool {
	for _, step := range []string{StepListing, StepDetail, StepRelationships, StepMatch, StepAsset, StepTelemetry} {
		if r := m.Row(step); r.Succeeded+r.Reused == 0 || r.Succeeded < r.Attempted {
			return false
		}
	}
	return true
}

// allLive reports whether every row rests on live evidence.
func (m *Matrix) allLive() bool {
	for _, row := range m.Steps {
		if row.Evidence != EvidenceLive {
			return false
		}
	}
	return true
}

// stepOfStage maps the operation that sends a request to its step.
var stepOfStage = map[string]string{
	pubg.StageTournaments: StepListing,
	pubg.StageTournament:  StepDetail,
	pubg.StageMatch:       StepMatch,
	pubg.StageTelemetry:   StepTelemetry,
}

// recorder counts what really goes through a transport.
type recorder struct {
	next http.RoundTripper

	mu     sync.Mutex
	steps  map[string]map[string]int // step → status → count
	limits int                       // responses to requests with the key that have X-RateLimit-Limit
	// matchBytes has an entry for each match ID requested in StepMatch: the
	// bytes read from its 200 responses, counted as in pubg.Payload.
	matchBytes map[string]int64
}

func newRecorder(next http.RoundTripper) *recorder {
	return &recorder{next: next, steps: map[string]map[string]int{}, matchBytes: map[string]int64{}}
}

// match returns the bytes read for a match document, and whether a GET was
// sent for it at all.
func (r *recorder) match(matchID string) (downloaded int64, requested bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	downloaded, requested = r.matchBytes[matchID]
	return downloaded, requested
}

func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	// A redirected request belongs to the step and match it started from. Its
	// context, and so its stage, is that of the first request.
	first := req
	for first.Response != nil && first.Response.Request != nil {
		first = first.Response.Request
	}
	step := stepOfStage[pubg.StageOf(req)]
	resp, err := r.next.RoundTrip(req)
	status := "no_response"
	r.mu.Lock()
	defer r.mu.Unlock()
	if err == nil && resp != nil {
		status = strconv.Itoa(resp.StatusCode)
		if (step == StepListing || step == StepDetail) && resp.Header.Get("X-RateLimit-Limit") != "" {
			r.limits++
		}
	}
	if r.steps[step] == nil {
		r.steps[step] = map[string]int{}
	}
	r.steps[step][status]++
	if step != StepMatch {
		return resp, err
	}
	matchID := path.Base(first.URL.Path)
	r.matchBytes[matchID] += 0 // requested, even if nothing is read
	if err == nil && resp != nil {
		counted := *resp // a mock may return the same response twice
		counted.Request = req
		if resp.StatusCode == http.StatusOK && resp.Body != nil {
			counted.Body = &countedBody{ReadCloser: resp.Body, add: func(n int) {
				r.mu.Lock()
				defer r.mu.Unlock()
				r.matchBytes[matchID] += int64(n)
			}}
		}
		resp = &counted
	}
	return resp, err
}

// countedBody reports how many bytes are read from a response body.
type countedBody struct {
	io.ReadCloser
	add func(n int)
}

func (b *countedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.add(n)
	return n, err
}

// fill copies the counts of a step into its row.
func (r *recorder) fill(row *Row) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for status, n := range r.steps[row.Step] {
		row.HTTPStatus[status] += n
		row.Requests += n
	}
}
