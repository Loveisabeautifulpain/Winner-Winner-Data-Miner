// Package tournament discovers the matches of tournaments, collects them with
// internal/collector and records which steps worked in a capability matrix.
//
// Run and Rerun refuse the real network. Callers inject routes and a mock
// transport, and everything Run writes is marked as mock evidence. RunLive
// collects a single match over the fixed routes of package pubg.
package tournament

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/collector"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/limiter"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

// SteamSuffix is added to the run ID for the separate run of Options.Steam.
const SteamSuffix = "-steam"

// Request policy of docs/research/pubg-api.md, as in internal/collector.
const (
	maxAttempts      = 3
	firstBackoff     = time.Second
	maxJitter        = 500 * time.Millisecond
	rateLimitBackoff = time.Minute
	maxRateLimitWait = time.Hour
)

// Options configures Run and Rerun.
type Options struct {
	DataDir string
	RunID   string // must be new
	// Shard under which tournament matches are requested and stored. It has no
	// default, and steam is refused so that the two sources never mix.
	Shard  string
	APIKey string                // sent to Routes only; not used by Rerun
	Routes pubg.TournamentRoutes // not used by Rerun

	// Steam holds existing Steam records, whose Source must be samples_api,
	// samples_file or ids_file. They are collected whatever happens to the
	// tournament part, in the run RunID + SteamSuffix. Its snapshot has the first
	// record of each match; sources.jsonl has a line per discovery method.
	Steam []discovery.Record

	// Collector configures requests and workers. Without an injected Transport
	// nothing is sent.
	Collector collector.Options
}

// Report is what Run or Rerun did.
type Report struct {
	Matrix Matrix
	// Complete is false if any part of the tournament data is missing. That
	// alone is not an error: the matrix says what is missing.
	Complete   bool
	Records    []discovery.Record // distinct tournament matches
	Conflicts  []string           // match IDs claimed by several tournaments
	Tournament collector.Report
	Steam      collector.Report // zero without Options.Steam
}

// Source is one line of snapshots/{run_id}/sources.jsonl, with the key shard,
// match, run and discovery method. There is a line only for a pair with a valid
// manifest. TournamentID is null for Steam, for a match
// claimed by several tournaments and for a link that the stored details no
// longer prove.
type Source struct {
	Shard           string    `json:"shard"`
	MatchID         string    `json:"match_id"`
	RunID           string    `json:"run_id"`
	DiscoveryMethod string    `json:"discovery_method"` // samples, explicit or tournament
	SourceType      string    `json:"source_type"`      // steam or tournament
	TournamentID    *string   `json:"tournament_id"`
	DiscoveredAt    time.Time `json:"discovered_at"`
	ManifestSHA256  string    `json:"manifest_sha256"`
	MatchPath       string    `json:"match_path"`
	TelemetryPath   string    `json:"telemetry_path"`
	TournamentPath  *string   `json:"tournament_path"`
}

type runner struct {
	opts      Options
	clock     limiter.Clock
	store     *storage.Store
	client    *pubg.TournamentClient
	quota     *limiter.Limiter
	net       *recorder         // every request of the tournament part
	transport http.RoundTripper // net, or what guards it
	evidence  string
	sampled   bool   // the scope is one match of one tournament
	selected  string // that tournament, known only to RunLive
	report    Report

	snapshotSource string // of the snapshot records
	detailDisputed bool   // the matrix of the earlier run contradicts its details
}

// Run lists tournaments, reads each distinct one, writes the distinct matches
// as runs/{run_id}/ids.jsonl and collects them. A step that fails is recorded
// in the matrix and is not an error. err is not nil for a refused run, a local
// failure or a canceled ctx. Without an injected transport Run writes a matrix
// of unknown steps and returns pubg.ErrTournamentLiveDisabled.
func Run(ctx context.Context, opts Options) (Report, error) {
	r, err := newRunner(opts)
	if err != nil {
		return Report{}, err
	}
	if pubg.IsRealNetwork(opts.Collector.Transport) {
		return r.disabled()
	}
	if err := checkShard(opts); err != nil {
		return Report{}, err
	}
	r.client, err = pubg.NewTournamentClient(opts.APIKey, opts.Routes, r.clientOptions())
	if err != nil {
		return Report{}, err
	}
	return r.run(ctx)
}

// clientOptions also creates the quota that the client reports to.
func (r *runner) clientOptions() pubg.Options {
	r.quota = limiter.New(limiter.DefaultRequests, limiter.DefaultWindow, r.clock)
	return pubg.Options{
		Transport:    r.transport,
		MaxBodyBytes: r.opts.Collector.MaxBodyBytes,
		Timeout:      r.opts.Collector.Timeout,
		Now:          r.clock.Now,
		OnResponse:   r.quota.Observe,
		OnRateLimited: func(retryAt time.Time) {
			if retryAt.IsZero() {
				retryAt = r.clock.Now().Add(rateLimitBackoff)
			}
			r.quota.Block(retryAt)
		},
	}
}

func (r *runner) run(ctx context.Context) (Report, error) {
	matchIDs, err := r.discover(ctx)
	if err == nil {
		records := discovery.BuildRecords(r.opts.Shard, r.snapshotSource, matchIDs, r.clock.Now())
		row := r.report.Matrix.Row(StepMatchIDs)
		row.Attempted, row.Succeeded = len(matchIDs), len(records)
		row.Scope = fmt.Sprintf("%d references, %d distinct", len(matchIDs), len(records))
		if r.sampled && len(records) > 0 {
			records = records[:1]
			row.Scope += ", only the first one selected"
		}
		r.report.Records = records
		_, err = discovery.WriteSnapshot(r.opts.DataDir, r.opts.RunID, records)
	}
	if err == nil {
		err = r.collect(ctx, r.opts.RunID)
	}
	return r.finish(err)
}

// Rerun collects the snapshot that Run wrote as fromRunID again, under the new
// opts.RunID and without any listing or detail request. Good pairs need no GET.
// Discovery steps count as reused as far as the stored listing and details
// prove them, so Report.Complete is true only for a complete original.
//
// A snapshot of RunLive keeps its scope of one match and is only verified: a
// damaged pair fails, and the injected transport is never used for it. Rows keep
// the evidence of the original run as far as its matrix, snapshot, sidecars and
// sources agree, and are EvidenceUnverified otherwise.
func Rerun(ctx context.Context, opts Options, fromRunID string) (Report, error) {
	r, err := newRunner(opts)
	if err != nil {
		return Report{}, err
	}
	if pubg.IsRealNetwork(opts.Collector.Transport) {
		return r.disabled()
	}
	if err := checkShard(opts); err != nil {
		return Report{}, err
	}
	if err := discovery.ValidateComponent("source run ID", fromRunID); err != nil {
		return Report{}, err
	}
	raw, err := os.ReadFile(filepath.Join(opts.DataDir, "runs", fromRunID, "ids.jsonl"))
	if err != nil {
		return Report{}, fmt.Errorf("read tournament snapshot: %w", err)
	}
	records, err := discovery.ParseSnapshot(raw)
	if err != nil {
		return Report{}, fmt.Errorf("tournament snapshot: %w", err)
	}
	stored, known := r.storedMatrix(fromRunID)
	evidence, label := origin(stored, known, records)
	r.evidence, r.report.Matrix = evidence, newMatrix(opts.RunID, label)
	r.checkRows(stored, label)
	live := len(records) > 0 && records[0].Source == discovery.SourceTournamentLive
	if live {
		r.snapshotSource = discovery.SourceTournamentLive
	}
	if live || evidence == EvidenceLive || stored.Scope == ScopeOneMatch {
		r.sampled, r.report.Matrix.Scope = true, ScopeOneMatch
	}
	if r.sampled || evidence == EvidenceUnverified {
		r.transport = offline{}
	}
	for _, record := range records {
		if record.Shard != opts.Shard || record.Source != r.snapshotSource {
			return Report{}, errors.New("snapshot is not a tournament snapshot of this shard")
		}
	}
	if records, err = distinct(records); err != nil {
		return Report{}, err
	}
	if r.sampled && len(records) > 1 {
		return Report{}, errors.New("tournament snapshot of one match has more than one")
	}
	r.report.Records = records
	for _, step := range []string{StepListing, StepDetail, StepRelationships, StepMatchIDs} {
		row := r.report.Matrix.Row(step)
		row.Reasons[ReasonReusedSnapshot]++
		if step == StepMatchIDs {
			row.Reused = len(records)
		}
	}
	return r.finish(r.collect(ctx, fromRunID))
}

// distinct drops repeated lines of a snapshot with a single shard and source.
// Lines that disagree about the same match make the snapshot unusable.
func distinct(records []discovery.Record) ([]discovery.Record, error) {
	first := map[string]discovery.Record{}
	var kept []discovery.Record
	for _, record := range records {
		if old, ok := first[record.MatchID]; !ok {
			first[record.MatchID] = record
			kept = append(kept, record)
		} else if !old.DiscoveredAt.Equal(record.DiscoveredAt) {
			return nil, errors.New("tournament snapshot has conflicting lines for one match")
		}
	}
	return kept, nil
}

// newRunner checks what every run needs, before anything is written or sent.
func newRunner(opts Options) (*runner, error) {
	if opts.DataDir == "" {
		return nil, errors.New("data root is empty")
	}
	if err := discovery.ValidateComponent("run ID", opts.RunID); err != nil {
		return nil, err
	}
	if err := checkSteam(opts.Steam); err != nil {
		return nil, err
	}
	for _, dir := range []string{
		filepath.Join("runs", opts.RunID), filepath.Join("runs", opts.RunID+SteamSuffix), filepath.Join("snapshots", opts.RunID),
	} {
		if _, err := os.Lstat(filepath.Join(opts.DataDir, dir)); err == nil {
			return nil, fmt.Errorf("%w: %s", discovery.ErrRunExists, opts.RunID)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("check run: %w", err)
		}
	}
	r := &runner{opts: opts, clock: opts.Collector.Clock, store: storage.New(opts.DataDir)}
	if r.clock == nil {
		r.clock = limiter.System{}
	}
	r.net = newRecorder(opts.Collector.Transport)
	r.transport = r.net
	r.evidence, r.snapshotSource = EvidenceMock, discovery.SourceTournamentMock
	r.report.Matrix = newMatrix(opts.RunID, r.evidence)
	return r, nil
}

func checkShard(opts Options) error {
	if err := discovery.ValidateComponent("shard", opts.Shard); err != nil {
		return err
	}
	if opts.Shard == "steam" {
		return errors.New("tournament matches cannot use the steam shard")
	}
	return nil
}

// steamMethods maps every accepted source of a Steam record to its
// discovery_method.
var steamMethods = map[string]string{
	discovery.SourceSamplesAPI:  "samples",
	discovery.SourceSamplesFile: "samples",
	discovery.SourceIDsFile:     "explicit",
}

func checkSteam(records []discovery.Record) error {
	for _, record := range records {
		if record.Shard != "steam" {
			return errors.New("a fallback record is not from Steam")
		}
		if _, ok := steamMethods[record.Source]; !ok {
			return errors.New("a fallback record has an unknown source") // not quoted: it is untrusted
		}
		if err := discovery.ValidateComponent("match ID", record.MatchID); err != nil {
			return err
		}
	}
	return nil
}

func (r *runner) disabled() (Report, error) {
	r.report.Matrix = newMatrix(r.opts.RunID, EvidenceNotRun)
	for i := range r.report.Matrix.Steps {
		r.report.Matrix.Steps[i].Reasons[ReasonLiveDisabled]++
	}
	return r.report, errors.Join(pubg.ErrTournamentLiveDisabled, r.writeMatrix())
}

// discover returns all match IDs, with duplicates. Failed requests are only
// recorded; err is a local failure or that of ctx.
func (r *runner) discover(ctx context.Context) (matchIDs []string, err error) {
	matrix := &r.report.Matrix
	var payload pubg.Payload
	var listed []string
	row := matrix.Row(StepListing)
	err = r.request(ctx, func() (err error) {
		payload, listed, err = r.client.List(ctx)
		return err
	})
	if err != nil {
		row.fail(reasonOf(err))
		return nil, localError(err)
	}
	row.ok()
	if err := r.store.SaveListing(r.opts.RunID, r.evidence, payload.Body, r.clock.Now()); err != nil {
		return nil, err
	}
	var tournaments []string
	seen := map[string]bool{}
	for _, id := range listed {
		if !seen[id] {
			seen[id] = true
			tournaments = append(tournaments, id)
		}
	}
	row.Scope = fmt.Sprintf("%d listed, %d distinct", len(listed), len(tournaments))
	if len(listed) == 0 {
		row.Reasons[ReasonEmpty]++
	}

	row, relations := matrix.Row(StepDetail), matrix.Row(StepRelationships)
	row.Scope = fmt.Sprintf("%d distinct tournaments", len(tournaments))
	if r.sampled {
		row.Scope, relations.Scope = scopeSelected, scopeSelected
		if !seen[r.selected] {
			row.Reasons[ReasonNotListed]++
			return nil, nil
		}
		tournaments = []string{r.selected}
	}
	if r.opts.Routes.Detail == nil {
		row.Reasons[ReasonRouteUnverified]++
		return nil, nil
	}
	for i, id := range tournaments {
		var refs []string
		var hasMatches bool
		err := r.request(ctx, func() (err error) {
			payload, refs, hasMatches, err = r.client.Detail(ctx, id)
			return err
		})
		if err != nil {
			reason := reasonOf(err)
			row.fail(reason)
			if err := localError(err); err != nil {
				return nil, err
			}
			if reason != pubg.ReasonRateLimited {
				continue
			}
			// The key is out of quota, so the other details would only wait.
			if left := len(tournaments) - i - 1; left > 0 {
				row.Reasons[ReasonNotTried] += left
			}
			break
		}
		row.ok()
		if hasMatches {
			relations.ok()
			if len(refs) == 0 {
				relations.Reasons[ReasonEmpty]++
			}
		} else {
			relations.fail(ReasonFieldMissing)
			relations.missing("data.relationships.matches.data")
		}
		var keys []storage.MatchKey
		for _, record := range discovery.BuildRecords(r.opts.Shard, "", refs, time.Time{}) {
			keys = append(keys, storage.MatchKey{Shard: record.Shard, MatchID: record.MatchID})
		}
		if err := r.store.SaveDetail(id, r.opts.RunID, r.evidence, payload.Body, r.clock.Now(), keys); err != nil {
			return nil, err
		}
		matchIDs = append(matchIDs, refs...)
	}
	return matchIDs, nil
}

// request sends one request within the quota and retries transient failures. A
// sampled run does not retry: the GET would be missing for a later step, so the
// run could no longer succeed.
func (r *runner) request(ctx context.Context, send func() error) error {
	for attempt, backoff := 1, firstBackoff; ; attempt, backoff = attempt+1, backoff*2 {
		if err := r.quota.Wait(ctx); err != nil {
			return err
		}
		err := send()
		var fetchErr *pubg.Error
		if err == nil || !errors.As(err, &fetchErr) {
			return err
		}
		if ctx.Err() != nil && (fetchErr.Transient() || fetchErr.Reason == pubg.ReasonCanceled) {
			return ctx.Err()
		}
		if r.sampled || !fetchErr.Transient() || attempt == maxAttempts {
			return err
		}
		wait := backoff + r.jitter()
		if fetchErr.Reason == pubg.ReasonRateLimited {
			wait = rateLimitBackoff
			if !fetchErr.RetryAt.IsZero() {
				wait = fetchErr.RetryAt.Sub(r.clock.Now())
			}
			if wait > maxRateLimitWait {
				return err
			}
		}
		if err := r.clock.Sleep(ctx, wait); err != nil {
			return err
		}
	}
}

func (r *runner) jitter() time.Duration {
	if r.opts.Collector.Jitter != nil {
		return r.opts.Collector.Jitter()
	}
	return time.Duration(rand.Int63n(int64(maxJitter) + 1))
}

func reasonOf(err error) string {
	var fetchErr *pubg.Error
	if errors.As(err, &fetchErr) {
		return fetchErr.Reason
	}
	return pubg.ReasonCanceled
}

// localError drops failures of a request, which belong in the matrix.
func localError(err error) error {
	var fetchErr *pubg.Error
	if errors.As(err, &fetchErr) {
		return nil
	}
	return err
}

// collect downloads the tournament matches and then, on its own, the Steam
// snapshot. detailRun is the run that stored the tournament details.
func (r *runner) collect(ctx context.Context, detailRun string) error {
	opts := r.opts.Collector
	opts.Transport = r.transport
	var err error
	r.report.Tournament, err = collector.Run(ctx, r.report.Records, r.opts.DataDir, r.opts.RunID, opts)
	r.countMatches()
	r.labelReused(detailRun)

	if len(r.opts.Steam) > 0 {
		steamRun := r.opts.RunID + SteamSuffix
		// The snapshot has one line per match. Options.Steam keeps every record,
		// so writeSources can still export each discovery method.
		records := firstOfEach(r.opts.Steam)
		_, steamErr := discovery.WriteSnapshot(r.opts.DataDir, steamRun, records)
		if steamErr == nil {
			r.report.Steam, steamErr = collector.Run(ctx, records, r.opts.DataDir, steamRun, r.opts.Collector)
		}
		err = errors.Join(err, steamErr)
	}
	return errors.Join(err, r.writeSources(detailRun))
}

// firstOfEach keeps the first record of each match. All records must have the
// same shard.
func firstOfEach(records []discovery.Record) []discovery.Record {
	seen := map[string]bool{}
	var kept []discovery.Record
	for _, record := range records {
		if !seen[record.MatchID] {
			seen[record.MatchID] = true
			kept = append(kept, record)
		}
	}
	return kept
}

// countMatches turns collector results into rows. A repaired pair can have
// reused one of its files, so each step is counted on its own.
func (r *runner) countMatches() {
	matrix := &r.report.Matrix
	match, asset, telemetry := matrix.Row(StepMatch), matrix.Row(StepAsset), matrix.Row(StepTelemetry)
	for _, row := range []*Row{match, asset, telemetry} {
		row.Scope = fmt.Sprintf("%d distinct matches", len(r.report.Records))
		if r.sampled {
			row.Scope = scopeFirstMatch
		}
	}
	metadata := matrix.Row(StepMetadata)
	metadata.Scope = "match attributes of verified pairs"
	for _, result := range r.report.Tournament.Results {
		// The result counts the bytes of both files, also after a failed write.
		// Telemetry is never empty, so anything beyond the match is telemetry.
		matchBytes, requested := r.net.match(result.MatchID)
		kept := result.DownloadedBytes == matchBytes
		switch {
		case result.Outcome == pubg.OutcomeSkipped:
			match.Reused++
			asset.Reused++
			telemetry.Reused++
		case result.Stage == pubg.StageMatch && isAssetReason(result.Reason):
			match.ok()
			asset.fail(result.Reason)
		case result.Stage == pubg.StageMatch:
			match.fail(result.Reason)
		case result.Stage == pubg.StageStorage && kept: // only the match was to be written
			match.fail(result.Reason)
			asset.ok()
			telemetry.Reused++
		default: // complete, or failed at telemetry or at storage after it
			if requested {
				match.ok()
				asset.ok()
			} else {
				match.Reused++
				asset.Reused++
			}
			switch {
			case result.Outcome == pubg.OutcomeFailed:
				telemetry.fail(result.Reason)
			case kept:
				telemetry.Reused++
			default:
				telemetry.ok()
			}
		}
		if result.Outcome != pubg.OutcomeFailed {
			r.checkMetadata(metadata, result.MatchID)
		}
	}
}

func isAssetReason(reason string) bool {
	return reason == pubg.ReasonAssetMissing || reason == pubg.ReasonAssetAmbiguous || reason == pubg.ReasonAssetURLInvalid
}

// checkMetadata looks for the attributes that Silver matches are built from.
func (r *runner) checkMetadata(row *Row, matchID string) {
	raw, err := r.store.Read(storage.Matches, r.opts.Shard, matchID)
	if err != nil {
		row.fail(pubg.ReasonInvalidSchema)
		return
	}
	attributes := json.RawMessage(raw)
	for _, name := range []string{"data", "attributes"} {
		if attributes, err = discovery.Field(attributes, name); err != nil {
			attributes = json.RawMessage("{}")
		}
	}
	complete := true
	for _, name := range []string{"createdAt", "duration", "gameMode", "mapName"} {
		if value, err := discovery.Field(attributes, name); err != nil || string(value) == "null" {
			row.missing("data.attributes." + name)
			complete = false
		}
	}
	if complete {
		row.ok()
	} else {
		row.fail(ReasonFieldMissing)
	}
}

// writeSources links every verified pair to where it was discovered.
func (r *runner) writeSources(detailRun string) error {
	ev, err := r.readEvidence(detailRun)
	if err != nil {
		return err
	}
	if detailRun != r.opts.RunID {
		r.reuse(ev)
	}
	relations := r.report.Matrix.Row(StepRelationships)
	if ev.lost {
		relations.fail(ReasonEvidenceUnproven) // even if no single link depends on it
	}
	var buf bytes.Buffer
	lines := json.NewEncoder(&buf)
	good := goodMatches(r.report.Tournament)
	inSnapshot := map[string]bool{}
	for _, record := range r.report.Records {
		inSnapshot[record.MatchID] = true
		owners := ev.owners[record.MatchID]
		linked := len(owners) == 1 && !ev.lost && !ev.suspect[record.MatchID]
		if len(owners) > 1 {
			r.report.Conflicts = append(r.report.Conflicts, record.MatchID)
			relations.fail(ReasonConflict) // which of them it belongs to is unknown
		} else if !linked {
			relations.fail(ReasonEvidenceUnproven)
		}
		line, ok := r.source(record, r.opts.RunID, good)
		if !ok {
			continue
		}
		line.SourceType, line.DiscoveryMethod = "tournament", "tournament"
		if linked {
			detailPath := storage.DetailPath(owners[0], detailRun)
			line.TournamentID, line.TournamentPath = &owners[0], &detailPath
		}
		if err := lines.Encode(line); err != nil {
			return fmt.Errorf("encode sources: %w", err)
		}
	}
	for id := range ev.owners {
		if !inSnapshot[id] {
			relations.fail(ReasonEvidenceUnproven) // the snapshot lost a match
		}
	}
	good = goodMatches(r.report.Steam)
	// The shard and the run are the same for all of them.
	type key struct{ matchID, method string }
	seen := map[key]bool{}
	for _, record := range r.opts.Steam {
		method := steamMethods[record.Source] // checked by checkSteam
		k := key{record.MatchID, method}
		if seen[k] {
			continue
		}
		seen[k] = true
		line, ok := r.source(record, r.opts.RunID+SteamSuffix, good)
		if !ok {
			continue
		}
		line.SourceType, line.DiscoveryMethod = "steam", method
		if err := lines.Encode(line); err != nil {
			return fmt.Errorf("encode sources: %w", err)
		}
	}
	return r.store.SaveSources(r.opts.RunID, buf.Bytes())
}

// goodMatches returns the match IDs that a run, which has a single shard,
// completed or verified.
func goodMatches(report collector.Report) map[string]bool {
	good := map[string]bool{}
	for _, result := range report.Results {
		if result.Outcome != pubg.OutcomeFailed {
			good[result.MatchID] = true
		}
	}
	return good
}

// source fills in the parts of a line that come from the stored pair. ok is
// false unless the pair is good.
func (r *runner) source(record discovery.Record, runID string, good map[string]bool) (line Source, ok bool) {
	if !good[record.MatchID] {
		return Source{}, false
	}
	if _, ok := r.store.Manifest(record.Shard, record.MatchID); !ok {
		return Source{}, false
	}
	manifest, err := r.store.Read(storage.Manifests, record.Shard, record.MatchID)
	if err != nil {
		return Source{}, false
	}
	return Source{
		Shard:          record.Shard,
		MatchID:        record.MatchID,
		RunID:          runID,
		DiscoveredAt:   record.DiscoveredAt,
		ManifestSHA256: storage.DigestOf(manifest).SHA256,
		MatchPath:      path.Join("bronze", storage.Matches, record.Shard, record.MatchID+".json"),
		TelemetryPath:  path.Join("bronze", storage.Telemetry, record.Shard, record.MatchID+".json"),
	}, true
}

// finish derives the summary rows and writes the matrix, also after an error.
func (r *runner) finish(runErr error) (Report, error) {
	matrix := &r.report.Matrix
	permission, quota, schema := matrix.Row(StepPermission), matrix.Row(StepQuota), matrix.Row(StepSchema)
	for _, step := range []string{StepListing, StepDetail, StepMatch, StepTelemetry} {
		row := matrix.Row(step)
		r.net.fill(row)

		denied := row.HTTPStatus["401"] + row.HTTPStatus["403"]
		if denied > 0 {
			permission.fail(step + "_denied")
		} else if row.HTTPStatus["200"] > 0 {
			permission.ok()
		}
		schema.Attempted += row.Succeeded
		schema.Succeeded += row.Succeeded
		for _, reason := range []string{
			pubg.ReasonInvalidJSON, pubg.ReasonInvalidSchema, pubg.ReasonIDMismatch, pubg.ReasonShardMismatch,
			pubg.ReasonTournamentMismatch, pubg.ReasonTelemetryEmpty, pubg.ReasonNoKnownEvent,
		} {
			if n := row.Reasons[reason]; n > 0 {
				schema.Attempted += n
				schema.Reasons[step+"_"+reason] += n
			}
		}
	}
	permission.Scope = "steps that got an answer"
	schema.Scope = "documents checked"
	quota.Scope = "responses to requests with the key"
	quota.Requests = matrix.Row(StepListing).Requests + matrix.Row(StepDetail).Requests
	quota.Attempted, quota.Succeeded = quota.Requests, r.net.limits
	if limited := matrix.Row(StepListing).HTTPStatus["429"] + matrix.Row(StepDetail).HTTPStatus["429"]; limited > 0 {
		quota.HTTPStatus["429"] = limited
		quota.Reasons[pubg.ReasonRateLimited] = limited
	}
	if quota.Succeeded < quota.Attempted {
		quota.missing("X-RateLimit-Limit")
	}
	// Age limits can only be measured on real matches of known age.
	matrix.Row(StepRetention).Reasons[ReasonNeedsLive]++

	for i := range matrix.Steps {
		row := &matrix.Steps[i]
		if row.Attempted == 0 && row.Reused == 0 && len(row.Reasons) == 0 {
			row.Reasons[ReasonNotReached]++
		}
		row.conclude()
	}
	r.report.Complete = runErr == nil && matrix.complete()
	if r.selected != "" && r.evidence == EvidenceLive {
		matrix.LiveVerification = LiveSampleIncomplete
		if r.report.Complete && matrix.allLive() {
			matrix.LiveVerification = LiveSampleComplete
		}
	}
	return r.report, errors.Join(runErr, r.writeMatrix())
}

func (r *runner) writeMatrix() error {
	matrix := &r.report.Matrix
	matrix.GeneratedAt = r.clock.Now().UTC()
	for i := range matrix.Steps {
		matrix.Steps[i].ObservedAt = matrix.GeneratedAt
	}
	raw, err := json.MarshalIndent(matrix, "", "  ")
	if err != nil {
		return fmt.Errorf("encode matrix: %w", err)
	}
	if err := storage.EnsureDir(r.opts.DataDir, "runs", r.opts.RunID); err != nil {
		return err
	}
	if err := storage.WriteFile(MatrixPath(r.opts.DataDir, r.opts.RunID), append(raw, '\n')); err != nil {
		return fmt.Errorf("write matrix: %w", err)
	}
	return nil
}
