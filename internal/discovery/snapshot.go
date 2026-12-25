package discovery

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// ErrRunExists is returned when the run ID already has an entry on disk.
var ErrRunExists = errors.New("run ID already exists")

// WriteSnapshot publishes records as {dataDir}/runs/{runID}/ids.jsonl and
// returns that path. The run directory is staged beside its destination and
// renamed into place, so readers see a complete snapshot or none, and an
// existing run is never overwritten.
//
// dataDir is the trusted storage boundary and may itself be a symlink. A runs
// entry inside it that is a symlink is rejected, so it cannot redirect writes
// elsewhere. The check is by path, not by open handle: it does not defend
// against another process that swaps directories while a snapshot is written.
func WriteSnapshot(dataDir, runID string, records []Record) (path string, err error) {
	if err := ValidateComponent("run ID", runID); err != nil {
		return "", err
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, r := range records {
		if err := ValidateComponent("shard", r.Shard); err != nil {
			return "", err
		}
		if err := ValidateComponent("match ID", r.MatchID); err != nil {
			return "", err
		}
		if err := enc.Encode(r); err != nil {
			return "", fmt.Errorf("encode snapshot: %w", err)
		}
	}

	runsDir := filepath.Join(dataDir, "runs")
	runDir := filepath.Join(runsDir, runID)
	if err := checkRunsDir(runsDir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	if err := checkAbsent(runDir); err != nil {
		return "", err
	}
	if err := os.MkdirAll(runsDir, 0o755); err != nil {
		return "", fmt.Errorf("create runs directory: %w", err)
	}
	// MkdirAll accepts a symlink to a directory, so check what is there now.
	if err := checkRunsDir(runsDir); err != nil {
		return "", err
	}

	// A dot is not allowed in run IDs, so staging can never shadow a run.
	staging, err := os.MkdirTemp(runsDir, ".tmp-")
	if err != nil {
		return "", fmt.Errorf("create staging directory: %w", err)
	}
	defer func() {
		if rmErr := os.RemoveAll(staging); rmErr != nil && err == nil {
			err = fmt.Errorf("snapshot published, but staging cleanup failed: %w", rmErr)
		}
	}()

	// MkdirTemp is always 0700; the nested directory honours the umask.
	stagedRun := filepath.Join(staging, runID)
	if err := os.Mkdir(stagedRun, 0o755); err != nil {
		return "", fmt.Errorf("create staged run: %w", err)
	}
	if err := writeSynced(filepath.Join(stagedRun, "ids.jsonl"), buf.Bytes()); err != nil {
		return "", fmt.Errorf("write snapshot: %w", err)
	}
	if err := os.Rename(stagedRun, runDir); err != nil {
		// A concurrent run may have won since the first check.
		if existsErr := checkAbsent(runDir); existsErr != nil {
			return "", existsErr
		}
		return "", fmt.Errorf("publish snapshot: %w", err)
	}
	return filepath.Join(runDir, "ids.jsonl"), nil
}

// checkRunsDir requires runsDir to be a real directory, not a symlink to one.
func checkRunsDir(runsDir string) error {
	info, err := os.Lstat(runsDir)
	if err != nil {
		return fmt.Errorf("check runs directory: %w", err)
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		return fmt.Errorf("runs directory %s is a symlink; refusing to write outside the data root", runsDir)
	}
	if !info.IsDir() {
		return fmt.Errorf("runs path %s is not a directory", runsDir)
	}
	return nil
}

func checkAbsent(runDir string) error {
	_, err := os.Lstat(runDir)
	if err == nil {
		return fmt.Errorf("%w: %s", ErrRunExists, runDir)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("check run directory: %w", err)
	}
	return nil
}

func writeSynced(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}
