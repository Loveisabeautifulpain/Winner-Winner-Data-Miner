// Package collector downloads the matches of a snapshot with a small worker
// pool. It retries transient failures, repairs incomplete Bronze pairs and
// skips pairs that are already good.
package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"path/filepath"
	"sync"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/limiter"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

// DefaultWorkers is the size of the worker pool unless configured.
const DefaultWorkers = 2

// Options configures Run and NewSamples. The zero value is ready for live use.
type Options struct {
	Bronze       storage.Backend      // nil selects the original local store
	Transport    http.RoundTripper    // nil means the real network; tests inject a mock safe for concurrent use
	Clock        limiter.Clock        // nil means the system clock
	Jitter       func() time.Duration // added to backoff; nil means random, 0 to 500 ms; must be safe for concurrent use
	Workers      int                  // <= 0 means DefaultWorkers
	Timeout      time.Duration        // per attempt, in real time; <= 0 means pubg.DefaultTimeout
	MaxBodyBytes int64                // <= 0 means pubg.DefaultMaxBodyBytes
	Version      string               // recorded in the summary

	// CreateResults creates results.jsonl, failing with fs.ErrExist if it
	// exists. nil means the real file; tests inject one that fails.
	CreateResults func(path string) (ResultsFile, error)
}

func (o Options) withDefaults() Options {
	if o.Clock == nil {
		o.Clock = limiter.System{}
	}
	if o.Jitter == nil {
		o.Jitter = randomJitter
	}
	if o.Workers <= 0 {
		o.Workers = DefaultWorkers
	}
	if o.Timeout <= 0 {
		o.Timeout = pubg.DefaultTimeout
	}
	if o.MaxBodyBytes <= 0 {
		o.MaxBodyBytes = pubg.DefaultMaxBodyBytes
	}
	if o.CreateResults == nil {
		o.CreateResults = createResults
	}
	return o
}

func (o Options) client() pubg.Options {
	return pubg.Options{Transport: o.Transport, MaxBodyBytes: o.MaxBodyBytes, Timeout: o.Timeout, Now: o.Clock.Now}
}

// Config is the part of the configuration recorded in a summary. It holds no
// key, URL or path.
type Config struct {
	Workers      int   `json:"workers"`
	TimeoutMS    int64 `json:"timeout_ms"`
	MaxBodyBytes int64 `json:"max_body_bytes"`
	MaxAttempts  int   `json:"max_attempts"`
}

// Summary is runs/{run_id}/summary.json. Attempted = Complete + Failed and
// UniqueIDs = Attempted + Skipped + Pending.
type Summary struct {
	RunID           string         `json:"run_id"`
	StartedAt       time.Time      `json:"started_at"`
	EndedAt         time.Time      `json:"ended_at"`
	DurationMS      int64          `json:"duration_ms"`
	Version         string         `json:"version"`
	Config          Config         `json:"config_redacted"`
	UniqueIDs       int            `json:"unique_ids"`
	Attempted       int            `json:"attempted"`
	Complete        int            `json:"complete"`
	Skipped         int            `json:"skipped"`
	Failed          int            `json:"failed"`
	Pending         int            `json:"pending"`
	Retries         int            `json:"retries"`          // of all matches, pending ones included
	DownloadedBytes int64          `json:"downloaded_bytes"` // likewise
	FailedByStage   map[string]int `json:"failed_by_stage"`
}

// Report is what Run did. Results are in the order they were finished, as in
// results.jsonl. Pending matches have no result; they include matches whose
// result could not be saved.
type Report struct {
	Summary Summary
	Results []pubg.Result
}

// SummaryPath is where Run writes its summary.
func SummaryPath(dataDir, runID string) string {
	return filepath.Join(dataDir, "runs", runID, "summary.json")
}

// Run collects each unique (shard, match ID) once. A match whose request
// fails is recorded and does not affect the others. A storage failure stops
// new matches from starting; matches in progress finish. When ctx ends,
// matches in progress are abandoned. Matches without a saved final result are
// pending, and err is then not nil. The summary therefore never counts more
// than results.jsonl holds. A pair whose result was lost is still in Bronze, so
// the next run skips it.
//
// Run owns dataDir: only one process may use it at a time. Report is empty if
// the run was refused before it started, and otherwise matches the summary.
func Run(ctx context.Context, records []discovery.Record, dataDir, runID string, opts Options) (report Report, err error) {
	opts = opts.withDefaults()
	if err := discovery.ValidateComponent("run ID", runID); err != nil {
		return Report{}, err
	}
	records, err = unique(records)
	if err != nil {
		return Report{}, err
	}

	// Find local problems before the first request.
	store := opts.Bronze
	if store == nil {
		store = storage.New(dataDir)
	}
	prepared := map[string]bool{}
	for _, r := range records {
		if !prepared[r.Shard] {
			if err := store.Preflight(ctx, r.Shard); err != nil {
				return Report{}, err
			}
			prepared[r.Shard] = true
		}
	}
	if err := storage.EnsureDir(dataDir, "runs", runID); err != nil {
		return Report{}, err
	}
	out, err := opts.CreateResults(pubg.ResultsPath(dataDir, runID))
	if errors.Is(err, fs.ErrExist) {
		return Report{}, fmt.Errorf("%w: %s", pubg.ErrResultsExist, runID)
	}
	if err != nil {
		return Report{}, fmt.Errorf("create results: %w", err)
	}

	report.Summary = Summary{
		RunID:     runID,
		StartedAt: opts.Clock.Now().UTC(),
		Version:   opts.Version,
		Config: Config{
			Workers:      opts.Workers,
			TimeoutMS:    opts.Timeout.Milliseconds(),
			MaxBodyBytes: opts.MaxBodyBytes,
			MaxAttempts:  maxAttempts,
		},
		UniqueIDs:     len(records),
		FailedByStage: map[string]int{},
	}
	w := &worker{
		client: pubg.NewClient(opts.client()),
		store:  store,
		clock:  opts.Clock,
		retry:  retrier{clock: opts.Clock, jitter: opts.Jitter},
	}
	runErr := w.all(ctx, records, opts.Workers, &resultLog{file: out}, &report)

	s := &report.Summary
	s.Attempted = s.Complete + s.Failed
	s.Pending = s.UniqueIDs - s.Attempted - s.Skipped
	if s.Pending > 0 {
		runErr = errors.Join(runErr, ctx.Err())
	}
	s.EndedAt = opts.Clock.Now().UTC()
	s.DurationMS = s.EndedAt.Sub(s.StartedAt).Milliseconds()
	// Every counted line was synced, so a failure here does not undo any.
	if err := out.Close(); err != nil {
		runErr = errors.Join(runErr, fmt.Errorf("close results: %w", err))
	}
	raw, err := json.MarshalIndent(s, "", "  ")
	if err == nil {
		err = storage.WriteFile(SummaryPath(dataDir, runID), append(raw, '\n'))
	}
	if err != nil {
		runErr = errors.Join(runErr, fmt.Errorf("write summary: %w", err))
	}
	return report, runErr
}

// unique validates every record and keeps the first of each (shard, match ID).
func unique(records []discovery.Record) ([]discovery.Record, error) {
	type key struct{ shard, matchID string }
	seen := map[key]bool{}
	var kept []discovery.Record
	for _, r := range records {
		if err := discovery.ValidateComponent("shard", r.Shard); err != nil {
			return nil, err
		}
		if err := discovery.ValidateComponent("match ID", r.MatchID); err != nil {
			return nil, err
		}
		if k := (key{r.Shard, r.MatchID}); !seen[k] {
			seen[k] = true
			kept = append(kept, r)
		}
	}
	return kept, nil
}

// worker holds what the goroutines of one run share.
type worker struct {
	client *pubg.Client
	store  storage.Backend
	clock  limiter.Clock
	retry  retrier
}

// outcome is how one match ended. Its result is final unless pending is set.
type outcome struct {
	result  pubg.Result
	retries int
	pending bool
	fatal   error // storage failure
}

// all runs the pool and records outcomes in report as they arrive.
func (w *worker) all(ctx context.Context, records []discovery.Record, workers int, lines *resultLog, report *Report) error {
	var mu sync.Mutex
	next, stopped := 0, false
	stop := func() {
		mu.Lock()
		defer mu.Unlock()
		stopped = true
	}
	take := func() (discovery.Record, bool) {
		mu.Lock()
		defer mu.Unlock()
		if stopped || ctx.Err() != nil || next == len(records) {
			return discovery.Record{}, false
		}
		next++
		return records[next-1], true
	}

	outcomes := make(chan outcome)
	var wg sync.WaitGroup
	for i := 0; i < min(workers, len(records)); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r, ok := take(); ok; r, ok = take() {
				o := w.one(ctx, r)
				if o.fatal != nil {
					stop() // before this worker asks for more
				}
				outcomes <- o
			}
		}()
	}
	go func() {
		wg.Wait()
		close(outcomes)
	}()

	var errs []error
	s := &report.Summary
	for o := range outcomes {
		s.Retries += o.retries
		s.DownloadedBytes += o.result.DownloadedBytes
		if o.fatal != nil {
			errs = append(errs, o.fatal)
		}
		if o.pending || lines.broken {
			continue
		}
		// Count only what was saved. Anything else stays pending.
		if err := lines.add(o.result); err != nil {
			stop()
			errs = append(errs, fmt.Errorf("write results: %w", err))
			continue
		}
		switch o.result.Outcome {
		case pubg.OutcomeComplete:
			s.Complete++
		case pubg.OutcomeSkipped:
			s.Skipped++
		default:
			s.Failed++
			s.FailedByStage[o.result.Stage]++
		}
		report.Results = append(report.Results, o.result)
	}
	return errors.Join(errs...)
}

// one brings a single match to a final result, unless ctx ends first.
func (w *worker) one(ctx context.Context, r discovery.Record) outcome {
	start := w.clock.Now()
	o := outcome{result: pubg.Result{Shard: r.Shard, MatchID: r.MatchID}}
	err := w.collect(ctx, r, &o)
	o.result.DurationMS = w.clock.Now().Sub(start).Milliseconds()

	var fetchErr *pubg.Error
	switch {
	case err == nil:
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		o.pending = true
	case errors.As(err, &fetchErr):
		o.result.Outcome, o.result.Stage, o.result.Reason = pubg.OutcomeFailed, fetchErr.Stage, fetchErr.Reason
	default:
		o.result.Outcome, o.result.Stage, o.result.Reason = pubg.OutcomeFailed, pubg.StageStorage, pubg.ReasonWriteFailed
		o.fatal = err
	}
	return o
}

// collect keeps every part on disk that is known to be good and downloads the
// rest. With a manifest, good means that the checksum matches. Without one the
// match must pass the same checks as a download, and the telemetry is always
// downloaded again through the asset link of the match: its content and its
// file name do not prove which match it belongs to. Nothing is replaced until
// all missing parts have been downloaded and validated.
func (w *worker) collect(ctx context.Context, r discovery.Record, o *outcome) error {
	release, err := w.store.Claim(ctx, r.Shard, r.MatchID)
	if err != nil {
		return err
	}
	defer release()

	old, hasManifest, raw, err := w.store.Lookup(ctx, r.Shard, r.MatchID)
	if err != nil {
		return err
	}
	var telemetryURL string
	var matchDigest, telemetryDigest storage.Digest
	matchOK, telemetryOK := false, false
	if raw != nil {
		matchDigest = storage.DigestOf(raw)
		if !hasManifest || matchDigest == old.Match() {
			telemetryURL, err = pubg.CheckMatch(raw, r.Shard, r.MatchID)
			matchOK = err == nil
		}
	}
	if hasManifest {
		telemetryDigest = old.Telemetry()
		telemetryOK, err = w.store.CheckTelemetry(ctx, r.Shard, r.MatchID, telemetryDigest)
		if err != nil {
			return err
		}
	}
	if matchOK && telemetryOK {
		o.result.Outcome = pubg.OutcomeSkipped
		return nil
	}

	// Attempts counts one for the match plus every retry.
	fetch := func(get func() (pubg.Payload, error)) ([]byte, error) {
		o.result.Attempts = max(o.result.Attempts, 1)
		var body []byte
		retries, err := w.retry.do(ctx, func() error {
			payload, err := get()
			o.result.DownloadedBytes += payload.DownloadedBytes
			body = payload.Body
			return err
		})
		o.retries += retries
		o.result.Attempts += retries
		return body, err
	}

	var newMatch, newTelemetry []byte
	if !matchOK {
		newMatch, err = fetch(func() (payload pubg.Payload, err error) {
			payload, telemetryURL, err = w.client.Match(ctx, r.Shard, r.MatchID)
			return payload, err
		})
		if err != nil {
			return err
		}
		matchDigest = storage.DigestOf(newMatch)
		// The telemetry belongs to the match in the manifest. If that is not
		// what came back, the link between the two is unproven.
		telemetryOK = telemetryOK && matchDigest == old.Match()
	}
	if !telemetryOK {
		newTelemetry, err = fetch(func() (pubg.Payload, error) { return w.client.Telemetry(ctx, telemetryURL) })
		if err != nil {
			return err
		}
		telemetryDigest = storage.DigestOf(newTelemetry)
	}

	err = w.store.Commit(ctx, newMatch, newTelemetry, storage.Manifest{
		SchemaVersion:         storage.SchemaVersion,
		Shard:                 r.Shard,
		MatchID:               r.MatchID,
		FetchedAt:             w.clock.Now().UTC(),
		MatchBytes:            matchDigest.Bytes,
		TelemetryBytes:        telemetryDigest.Bytes,
		MatchSHA256:           matchDigest.SHA256,
		TelemetrySHA256:       telemetryDigest.SHA256,
		TelemetryVerification: storage.VerifiedByAssetLink,
		Status:                storage.StatusComplete,
	})
	if err == nil {
		o.result.Outcome = pubg.OutcomeComplete
	}
	return err
}
