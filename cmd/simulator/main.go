// Command simulator replays a stored match into a local JSONL file.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/limiter"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/simulator"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

const usage = `usage:
  simulator --source steam --match-id ID --out-dir NEW_DIR [--speed N] [--data-dir DIR]
  simulator --source tournament --shard SHARD --match-id ID --tournament-id ID --sources-snapshot ID --out-dir NEW_DIR [--speed N] [--data-dir DIR]`

const (
	exitOK    = 0
	exitError = 1
	exitUsage = 2
)

// Files in the output directory.
const (
	manifestFile = "manifest.json" // the frozen input, written before the replay
	recordsFile  = "records.jsonl"
	reportFile   = "report.json"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, stop) // a second signal kills the process as usual
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr, limiter.System{}))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer, clock limiter.Clock) int {
	flags := flag.NewFlagSet("simulator", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var sel simulator.Selection
	flags.StringVar(&sel.SourceType, "source", "", "steam or tournament (required)")
	flags.StringVar(&sel.Shard, "shard", "steam", "shard of the match")
	flags.StringVar(&sel.MatchID, "match-id", "", "match to replay (required)")
	flags.StringVar(&sel.TournamentID, "tournament-id", "", "tournament of the match")
	flags.StringVar(&sel.SourcesSnapshotID, "sources-snapshot", "", "snapshot whose sources.jsonl links the match to the tournament")
	speed := flags.Float64("speed", 1, "playback speed, e.g. 1, 5, 10 or 30")
	dataDir := flags.String("data-dir", "data", "data root, only read")
	outDir := flags.String("out-dir", "", "directory to create for the output (required)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	err := errors.Join(sel.Validate(), simulator.ValidateSpeed(*speed))
	switch {
	case err != nil:
	case flags.NArg() > 0:
		err = errors.New("unexpected argument")
	case *dataDir == "":
		err = errors.New("--data-dir is empty")
	case *outDir == "":
		err = errors.New("--out-dir is required")
	}
	if err != nil {
		fmt.Fprintf(stderr, "simulator: %v\n%s\n", err, usage)
		return exitUsage
	}

	report, err := replay(ctx, sel, *speed, *dataDir, *outDir, clock)
	if report.Status != "" {
		fmt.Fprintf(stdout, "%s: %d input, %d sent, %d rejected in %.3fs; output in %s\n",
			report.Status, report.InputCount, report.SentCount, report.RejectedCount, report.ElapsedSeconds, filepath.Clean(*outDir))
	}
	if err != nil {
		fmt.Fprintf(stderr, "simulator: %v\n", err)
		return exitError
	}
	return exitOK
}

func replay(ctx context.Context, sel simulator.Selection, speed float64, dataDir, outDir string, clock limiter.Clock) (simulator.Report, error) {
	in, err := simulator.LoadBronze(dataDir, sel)
	if err != nil {
		return simulator.Report{}, err
	}
	outDir, err = createOutput(dataDir, outDir)
	if err != nil {
		return simulator.Report{}, err
	}
	if err := writeJSON(filepath.Join(outDir, manifestFile), in.Manifest()); err != nil {
		return simulator.Report{}, err
	}
	file, err := os.OpenFile(filepath.Join(outDir, recordsFile), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return simulator.Report{}, err
	}
	report, err := simulator.Run(ctx, in, simulator.NewJSONLSink(file), simulator.Options{Speed: speed, Clock: clock})
	saveErr := errors.Join(file.Sync(), file.Close())
	if report.Status == "" {
		return report, errors.Join(err, saveErr)
	}
	if saveErr != nil && err == nil { // the acknowledged records may be lost
		report.Status, report.Reason = simulator.StatusFailed, simulator.ReasonSink
	}
	return report, errors.Join(err, saveErr, writeJSON(filepath.Join(outDir, reportFile), report))
}

// createOutput creates outDir, which must be new and outside Bronze. It returns
// the path that it checked and created: absolute and without symlinks. Callers
// must write there, because outDir itself may lead elsewhere.
func createOutput(dataDir, outDir string) (string, error) {
	bronze, err := resolve(filepath.Join(dataDir, "bronze"))
	if err != nil {
		return "", err
	}
	outDir = filepath.Clean(outDir)
	parent, err := resolve(filepath.Dir(outDir))
	if err != nil {
		return "", fmt.Errorf("parent of --out-dir: %w", err)
	}
	rel, err := filepath.Rel(bronze, parent)
	if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", errors.New("--out-dir must not be inside Bronze")
	}
	created := filepath.Join(parent, filepath.Base(outDir))
	if err := os.Mkdir(created, 0o700); err != nil {
		return "", err
	}
	return created, nil
}

// resolve returns the absolute path without symlinks of an existing file. The
// working directory is resolved first, since Getwd may return a symlink.
func resolve(path string) (string, error) {
	if !filepath.IsAbs(path) {
		dir, err := os.Getwd()
		if err != nil {
			return "", err
		}
		if dir, err = filepath.EvalSymlinks(dir); err != nil {
			return "", err
		}
		path = filepath.Join(dir, path)
	}
	return filepath.EvalSymlinks(path)
}

func writeJSON(path string, value any) error {
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return storage.WriteFile(path, append(raw, '\n'))
}
