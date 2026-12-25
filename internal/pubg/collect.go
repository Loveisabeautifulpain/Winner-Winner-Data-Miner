package pubg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
)

// Outcomes recorded in results.jsonl.
const (
	OutcomeComplete = "complete"
	OutcomeFailed   = "failed"
)

// ErrResultsExist is returned when the run already has a results.jsonl.
var ErrResultsExist = errors.New("run already has results")

// Result is one line of runs/{run_id}/results.jsonl. Stage and Reason are
// empty for a complete match.
type Result struct {
	Shard           string `json:"shard"`
	MatchID         string `json:"match_id"`
	Outcome         string `json:"outcome"`
	Stage           string `json:"stage"`
	Reason          string `json:"reason"`
	Attempts        int    `json:"attempts"`
	DurationMS      int64  `json:"duration_ms"`
	DownloadedBytes int64  `json:"downloaded_bytes"`
}

// Collect downloads each unique (shard, match ID) in order, one at a time, and
// writes one result line per match. A match is written to Bronze only after
// both its files were fetched and validated. A fetch failure is recorded and
// the next match continues. A storage failure or a canceled ctx stops the run
// and returns the results so far; the match interrupted by ctx has no result.
//
// dataDir is trusted, as in discovery.WriteSnapshot. Directories inside it
// must not be symlinks.
func Collect(ctx context.Context, client *Client, records []discovery.Record, dataDir, runID string) (results []Result, err error) {
	if err := discovery.ValidateComponent("run ID", runID); err != nil {
		return nil, err
	}
	for _, r := range records {
		if err := discovery.ValidateComponent("shard", r.Shard); err != nil {
			return nil, err
		}
		if err := discovery.ValidateComponent("match ID", r.MatchID); err != nil {
			return nil, err
		}
	}

	// Find local problems before the first request.
	for _, r := range records {
		for _, kind := range []string{"matches", "telemetry"} {
			if err := ensureDir(dataDir, "bronze", kind, r.Shard); err != nil {
				return nil, err
			}
		}
	}
	if err := ensureDir(dataDir, "runs", runID); err != nil {
		return nil, err
	}
	out, err := os.OpenFile(ResultsPath(dataDir, runID), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("%w: %s", ErrResultsExist, runID)
	}
	if err != nil {
		return nil, fmt.Errorf("create results: %w", err)
	}
	defer func() { err = errors.Join(err, out.Sync(), out.Close()) }()
	lines := json.NewEncoder(out)

	type key struct{ shard, matchID string }
	seen := map[key]bool{}
	for _, r := range records {
		k := key{r.Shard, r.MatchID}
		if seen[k] {
			continue
		}
		seen[k] = true
		if err := ctx.Err(); err != nil {
			return results, err
		}
		result, matchErr := collectOne(ctx, client, r, dataDir)
		if err := ctx.Err(); err != nil && result.Outcome != OutcomeComplete {
			return results, err
		}
		if err := lines.Encode(result); err != nil {
			return results, fmt.Errorf("write results: %w", err)
		}
		results = append(results, result)
		if result.Stage == StageStorage {
			return results, matchErr
		}
	}
	return results, nil
}

// ResultsPath is where Collect writes its result lines.
func ResultsPath(dataDir, runID string) string {
	return filepath.Join(dataDir, "runs", runID, "results.jsonl")
}

func collectOne(ctx context.Context, client *Client, r discovery.Record, dataDir string) (Result, error) {
	start := time.Now()
	result := Result{Shard: r.Shard, MatchID: r.MatchID, Outcome: OutcomeComplete, Attempts: 1}
	err := func() error {
		match, telemetryURL, err := client.Match(ctx, r.Shard, r.MatchID)
		result.DownloadedBytes += match.DownloadedBytes
		if err != nil {
			return err
		}
		telemetry, err := client.Telemetry(ctx, telemetryURL)
		result.DownloadedBytes += telemetry.DownloadedBytes
		if err != nil {
			return err
		}
		return writePair(dataDir, r, match.Body, telemetry.Body)
	}()
	result.DurationMS = time.Since(start).Milliseconds()
	if err != nil {
		result.Outcome = OutcomeFailed
		var fetchErr *Error
		if errors.As(err, &fetchErr) {
			result.Stage, result.Reason = fetchErr.Stage, fetchErr.Reason
		} else {
			result.Stage, result.Reason = StageStorage, ReasonWriteFailed
		}
	}
	return result, err
}

// rename and remove are replaced by tests to make publishing or rollback fail.
var (
	rename = os.Rename
	remove = os.Remove
)

// bronzeFile is one half of a pair on its way to path. The staging directory
// sits next to path, so moving files between them is a plain rename.
type bronzeFile struct {
	kind      string
	data      []byte
	path      string
	staging   string // holds "new" and, once set aside, "old"
	setAside  bool   // the previous file was moved to staging
	published bool   // the new file is at path
}

// writePair replaces the match and telemetry files together. Both new files
// are staged first, then both old ones are set aside, then both new ones are
// published. Old and new files are therefore never paired, even if the process
// dies halfway, and a failed step puts the old pair back where possible.
func writePair(dataDir string, r discovery.Record, match, telemetry []byte) (err error) {
	files := []*bronzeFile{{kind: "matches", data: match}, {kind: "telemetry", data: telemetry}}
	defer func() {
		if err != nil {
			err = errors.Join(err, rollback(files))
		}
		for _, f := range files {
			// After a failed rollback staging holds the only copy of the old file.
			if f.staging != "" && !f.setAside {
				os.RemoveAll(f.staging)
			}
		}
	}()

	for _, f := range files {
		dir := filepath.Join(dataDir, "bronze", f.kind, r.Shard)
		f.path = filepath.Join(dir, r.MatchID+".json")
		if info, err := os.Lstat(f.path); err == nil && info.IsDir() {
			return fmt.Errorf("write %s file: %s is a directory", f.kind, f.path)
		}
		if f.staging, err = os.MkdirTemp(dir, ".tmp-*"); err != nil {
			return fmt.Errorf("stage %s file: %w", f.kind, err)
		}
		if err := writeSynced(filepath.Join(f.staging, "new"), f.data); err != nil {
			return fmt.Errorf("stage %s file: %w", f.kind, err)
		}
	}
	for _, f := range files {
		err := rename(f.path, filepath.Join(f.staging, "old"))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("set aside old %s file: %w", f.kind, err)
		}
		f.setAside = err == nil
	}
	for _, f := range files {
		if err := rename(filepath.Join(f.staging, "new"), f.path); err != nil {
			return fmt.Errorf("publish %s file: %w", f.kind, err)
		}
		f.published = true
	}
	for _, f := range files {
		f.setAside = false // the old file is no longer needed
	}
	return nil
}

// rollback removes every new file before restoring any old one. If a new file
// can be neither removed nor overwritten by its old version, the old files after
// it stay in staging, so old and new are never paired. Files are published in
// order, so no old file is restored before such a new file is found. setAside
// stays true for a file that was not restored.
func rollback(files []*bronzeFile) error {
	var errs []error
	for _, f := range files {
		if f.published {
			if err := remove(f.path); err != nil {
				errs = append(errs, fmt.Errorf("remove new %s file: %w", f.kind, err))
				continue
			}
			f.published = false
		}
	}
	newFileLeft := false
	for _, f := range files {
		if f.setAside {
			err := errors.New("a new file is still in place")
			if !newFileLeft {
				err = rename(filepath.Join(f.staging, "old"), f.path)
			}
			if err != nil {
				errs = append(errs, fmt.Errorf("restore old %s file, kept in %s: %w", f.kind, f.staging, err))
			} else {
				f.setAside, f.published = false, false
			}
		}
		newFileLeft = newFileLeft || f.published
	}
	return errors.Join(errs...)
}

func writeSynced(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	return errors.Join(err, file.Close())
}

// ensureDir creates root/parts... and requires every part to be a real
// directory, so a symlink inside the data root cannot redirect writes.
func ensureDir(root string, parts ...string) error {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return fmt.Errorf("create data root: %w", err)
	}
	dir := root
	for _, part := range parts {
		dir = filepath.Join(dir, part)
		if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("create directory: %w", err)
		}
		info, err := os.Lstat(dir)
		if err != nil {
			return fmt.Errorf("check directory: %w", err)
		}
		if !info.IsDir() {
			return fmt.Errorf("%s is a symlink or a file, want a real directory", dir)
		}
	}
	return nil
}
