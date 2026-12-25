// Command collector gathers PUBG match data for offline analysis.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/collector"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/limiter"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
)

const usage = `usage:
  collector discover --shard SHARD (--input FILE | --ids FILE | --live [--created-at-start TIME]) --run-id ID [--data-dir DIR]
  collector collect --snapshot FILE --run-id ID [--data-dir DIR] [--workers N] [--timeout DURATION] [--max-body-bytes N]`

// version is set by -ldflags "-X main.version=..." in builds without VCS data.
var version = ""

const (
	exitOK    = 0
	exitError = 1
	exitUsage = 2
)

const apiKeyEnv = "PUBG_API_KEY"

// The Samples filter must be at least 24 hours old and within 14 days.
const (
	minSampleAge = 24 * time.Hour
	maxSampleAge = 14 * 24 * time.Hour
)

// deps are the parts of the outside world that tests replace.
type deps struct {
	ctx       context.Context // nil means context.Background()
	now       func() time.Time
	getenv    func(string) string
	transport http.RoundTripper // nil means the real network
	clock     limiter.Clock     // for quota, backoff and run times; nil means the system clock

	createResults func(path string) (collector.ResultsFile, error) // nil means the real file
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, time.Now))
}

func run(args []string, stdout, stderr io.Writer, now func() time.Time) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, stop) // a second signal kills the process as usual
	return runWith(args, stdout, stderr, deps{ctx: ctx, now: now, getenv: os.Getenv})
}

func runWith(args []string, stdout, stderr io.Writer, d deps) int {
	if d.ctx == nil {
		d.ctx = context.Background()
	}
	if len(args) > 0 {
		switch args[0] {
		case "discover":
			return runDiscover(args[1:], stdout, stderr, d)
		case "collect":
			return runCollect(args[1:], stdout, stderr, d)
		}
	}
	fmt.Fprintln(stderr, usage)
	return exitUsage
}

func runDiscover(args []string, stdout, stderr io.Writer, d deps) int {
	flags := flag.NewFlagSet("discover", flag.ContinueOnError)
	flags.SetOutput(stderr)
	shard := flags.String("shard", "", "platform shard, e.g. steam (required)")
	input := flags.String("input", "", "Samples JSON file; mutually exclusive with --ids and --live")
	idsFile := flags.String("ids", "", "text file with one match ID per line; mutually exclusive with --input and --live")
	live := flags.Bool("live", false, "call the PUBG Samples API using the key in "+apiKeyEnv+"; mutually exclusive with --input and --ids")
	createdAt := flags.String("created-at-start", "", "with --live: RFC 3339 time between 24 hours and 14 days ago; default is the latest sample")
	dataDir := flags.String("data-dir", "data", "data root")
	runID := flags.String("run-id", "", "new run ID (required)")
	if err := flags.Parse(args); err != nil {
		return parseExit(err)
	}

	// Presence, not value, decides which source was chosen: --input= counts.
	given := givenFlags(flags)
	err := checkInputs(given["input"], given["ids"], *live, *input, *idsFile)
	if err == nil {
		err = discovery.ValidateComponent("shard", *shard)
	}
	if err == nil {
		err = checkArgs(flags.Args(), *runID, *dataDir)
	}
	var createdAtStart time.Time
	if err == nil && given["created-at-start"] {
		createdAtStart, err = parseCreatedAtStart(*createdAt, *live, d.now())
	}
	if err != nil {
		fmt.Fprintf(stderr, "discover: %v\n%s\n", err, usage)
		return exitUsage
	}

	var path string
	var count int
	if *live {
		path, count, err = discoverLive(*shard, *runID, *dataDir, createdAtStart, d)
	} else {
		path, count, err = discover(*shard, *runID, *input, *idsFile, *dataDir, d.now)
	}
	if err != nil {
		fmt.Fprintf(stderr, "discover: %v\n", err)
		return exitError
	}
	fmt.Fprintf(stdout, "wrote %d unique match IDs to %s\n", count, path)
	return exitOK
}

func runCollect(args []string, stdout, stderr io.Writer, d deps) int {
	flags := flag.NewFlagSet("collect", flag.ContinueOnError)
	flags.SetOutput(stderr)
	snapshot := flags.String("snapshot", "", "ids.jsonl written by discover (required)")
	dataDir := flags.String("data-dir", "data", "data root")
	runID := flags.String("run-id", "", "run ID without results yet (required)")
	workers := flags.Int("workers", collector.DefaultWorkers, "matches collected at the same time")
	timeout := flags.Duration("timeout", pubg.DefaultTimeout, "limit for one attempt of one request, e.g. 90s")
	maxBody := flags.Int64("max-body-bytes", pubg.DefaultMaxBodyBytes, "limit for one response body after decompression")
	if err := flags.Parse(args); err != nil {
		return parseExit(err)
	}
	err := checkArgs(flags.Args(), *runID, *dataDir)
	switch {
	case err != nil:
	case *snapshot == "":
		err = errors.New("--snapshot is required")
	case *workers <= 0:
		err = errors.New("--workers must be positive")
	case *timeout <= 0:
		err = errors.New("--timeout must be positive")
	case *maxBody <= 0:
		err = errors.New("--max-body-bytes must be positive")
	}
	if err != nil {
		fmt.Fprintf(stderr, "collect: %v\n%s\n", err, usage)
		return exitUsage
	}

	raw, err := os.ReadFile(*snapshot)
	if err != nil {
		fmt.Fprintf(stderr, "collect: read snapshot: %v\n", err)
		return exitError
	}
	records, err := discovery.ParseSnapshot(raw)
	if err != nil {
		fmt.Fprintf(stderr, "collect: %s: %v\n", *snapshot, err)
		return exitError
	}
	report, err := collector.Run(d.ctx, records, *dataDir, *runID, collector.Options{
		Transport:     d.transport,
		Clock:         d.clock,
		Workers:       *workers,
		Timeout:       *timeout,
		MaxBodyBytes:  *maxBody,
		Version:       buildVersion(),
		CreateResults: d.createResults,
	})
	for _, r := range report.Results {
		if r.Outcome == pubg.OutcomeFailed {
			fmt.Fprintf(stderr, "collect: %s/%s: %s: %s\n", r.Shard, r.MatchID, r.Stage, r.Reason)
		}
	}
	if err != nil {
		fmt.Fprintf(stderr, "collect: stopped: %v\n", err)
	}
	s := report.Summary
	if s.RunID != "" {
		fmt.Fprintf(stdout, "%d complete, %d failed, %d skipped, %d pending; results in %s\n",
			s.Complete, s.Failed, s.Skipped, s.Pending, pubg.ResultsPath(*dataDir, *runID))
	}
	if err != nil || s.Failed > 0 || s.Pending > 0 {
		return exitError
	}
	return exitOK
}

// buildVersion is the injected version, else the commit Go recorded, else dev.
func buildVersion() string {
	if version != "" {
		return version
	}
	revision, modified := "dev", ""
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			switch {
			case s.Key == "vcs.revision":
				revision = s.Value
			case s.Key == "vcs.modified" && s.Value == "true":
				modified = "-modified"
			}
		}
	}
	return revision + modified
}

func parseExit(err error) int {
	if errors.Is(err, flag.ErrHelp) {
		return exitOK
	}
	return exitUsage
}

func givenFlags(flags *flag.FlagSet) map[string]bool {
	given := map[string]bool{}
	flags.Visit(func(f *flag.Flag) { given[f.Name] = true })
	return given
}

func checkInputs(hasInput, hasIDs, live bool, input, idsFile string) error {
	switch {
	case hasInput && hasIDs, live && (hasInput || hasIDs):
		return errors.New("--input, --ids and --live are mutually exclusive")
	case !hasInput && !hasIDs && !live:
		return errors.New("exactly one of --input, --ids or --live is required")
	case hasInput && input == "":
		return errors.New("--input is empty")
	case hasIDs && idsFile == "":
		return errors.New("--ids is empty")
	}
	return nil
}

func checkArgs(extra []string, runID, dataDir string) error {
	if len(extra) > 0 {
		return fmt.Errorf("unexpected argument %q", extra[0])
	}
	if dataDir == "" {
		return errors.New("--data-dir is empty")
	}
	return discovery.ValidateComponent("run ID", runID)
}

func parseCreatedAtStart(value string, live bool, now time.Time) (time.Time, error) {
	if !live {
		return time.Time{}, errors.New("--created-at-start requires --live")
	}
	at, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, errors.New("--created-at-start is not an RFC 3339 time, e.g. 2026-12-20T00:00:00Z")
	}
	if age := now.Sub(at); age < minSampleAge || age > maxSampleAge {
		return time.Time{}, errors.New("--created-at-start must be between 24 hours and 14 days ago")
	}
	return at.UTC(), nil
}

func discover(shard, runID, input, idsFile, dataDir string, now func() time.Time) (string, int, error) {
	file, source, parse := input, discovery.SourceSamplesFile, discovery.ParseSamples
	if idsFile != "" {
		file, source, parse = idsFile, discovery.SourceIDsFile, discovery.ParseIDs
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		return "", 0, fmt.Errorf("read input: %w", err)
	}
	ids, err := parse(raw)
	if err != nil {
		return "", 0, fmt.Errorf("%s: %w", file, err)
	}
	records := discovery.BuildRecords(shard, source, ids, now())
	path, err := discovery.WriteSnapshot(dataDir, runID, records)
	return path, len(records), err
}

func discoverLive(shard, runID, dataDir string, createdAtStart time.Time, d deps) (string, int, error) {
	samples, err := collector.NewSamples(d.getenv(apiKeyEnv), collector.Options{Transport: d.transport, Clock: d.clock})
	if err != nil {
		return "", 0, fmt.Errorf("%s: %w", apiKeyEnv, err)
	}
	// WriteSnapshot has the final say; this avoids spending quota on a lost cause.
	if _, err := os.Lstat(filepath.Join(dataDir, "runs", runID)); err == nil {
		return "", 0, fmt.Errorf("%w: %s", discovery.ErrRunExists, runID)
	}
	ids, err := samples.MatchIDs(d.ctx, shard, createdAtStart)
	if err != nil {
		return "", 0, err
	}
	records := discovery.BuildRecords(shard, discovery.SourceSamplesAPI, ids, d.now())
	path, err := discovery.WriteSnapshot(dataDir, runID, records)
	return path, len(records), err
}
