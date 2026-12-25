// Command collector gathers PUBG match data for offline analysis.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
)

const usage = "usage: collector discover --shard SHARD (--input FILE | --ids FILE) --run-id ID [--data-dir DIR]"

const (
	exitOK    = 0
	exitError = 1
	exitUsage = 2
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, time.Now))
}

func run(args []string, stdout, stderr io.Writer, now func() time.Time) int {
	if len(args) == 0 || args[0] != "discover" {
		fmt.Fprintln(stderr, usage)
		return exitUsage
	}

	flags := flag.NewFlagSet("discover", flag.ContinueOnError)
	flags.SetOutput(stderr)
	shard := flags.String("shard", "", "platform shard, e.g. steam (required)")
	input := flags.String("input", "", "Samples JSON file; mutually exclusive with --ids")
	idsFile := flags.String("ids", "", "text file with one match ID per line; mutually exclusive with --input")
	dataDir := flags.String("data-dir", "data", "data root")
	runID := flags.String("run-id", "", "new run ID (required)")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}

	// Presence, not value, decides which source was chosen: --input= counts.
	given := map[string]bool{}
	flags.Visit(func(f *flag.Flag) { given[f.Name] = true })
	err := checkInputs(given["input"], given["ids"], *input, *idsFile)
	if err == nil {
		err = checkArgs(flags.Args(), *shard, *runID, *dataDir)
	}
	if err != nil {
		fmt.Fprintf(stderr, "discover: %v\n%s\n", err, usage)
		return exitUsage
	}

	path, count, err := discover(*shard, *runID, *input, *idsFile, *dataDir, now)
	if err != nil {
		fmt.Fprintf(stderr, "discover: %v\n", err)
		return exitError
	}
	fmt.Fprintf(stdout, "wrote %d unique match IDs to %s\n", count, path)
	return exitOK
}

func checkInputs(hasInput, hasIDs bool, input, idsFile string) error {
	switch {
	case hasInput && hasIDs:
		return errors.New("--input and --ids are mutually exclusive")
	case !hasInput && !hasIDs:
		return errors.New("exactly one of --input or --ids is required")
	case hasInput && input == "":
		return errors.New("--input is empty")
	case hasIDs && idsFile == "":
		return errors.New("--ids is empty")
	}
	return nil
}

func checkArgs(extra []string, shard, runID, dataDir string) error {
	if len(extra) > 0 {
		return fmt.Errorf("unexpected argument %q", extra[0])
	}
	if dataDir == "" {
		return errors.New("--data-dir is empty")
	}
	if err := discovery.ValidateComponent("shard", shard); err != nil {
		return err
	}
	return discovery.ValidateComponent("run ID", runID)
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
