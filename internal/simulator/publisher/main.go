// Command publisher sends a stored match to Kafka, either as a new pair (path A)
// or as a replay (path B). It prints the report as one line of JSON.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/simulator"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

const (
	modeIncremental = "incremental"
	modeSimulation  = "simulation"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// run returns 0 if the session is complete, 1 if it failed and 2 for bad usage.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("publisher", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var sel simulator.Selection
	var cfg simulator.KafkaConfig
	var opts simulator.Options
	mode := flags.String("mode", "", "incremental (path A) or simulation (path B)")
	flags.StringVar(&sel.SourceType, "source", simulator.SourceSteam, "steam or tournament")
	flags.StringVar(&sel.Shard, "shard", "steam", "shard of the match")
	flags.StringVar(&sel.MatchID, "match-id", "", "match to publish (required)")
	flags.StringVar(&sel.TournamentID, "tournament-id", "", "tournament of the match")
	flags.StringVar(&sel.SourcesSnapshotID, "sources-snapshot", "", "snapshot whose sources.jsonl links the match to the tournament")
	flags.Float64Var(&opts.Speed, "speed", 1, "playback speed of a simulation")
	flags.IntVar(&opts.QueueSize, "queue", 100, "events that may wait for an acknowledgement")
	flags.StringVar(&cfg.Broker, "broker", "127.0.0.1:9092", "host:port of the broker")
	flags.IntVar(&cfg.Attempts, "attempts", simulator.DefaultKafkaAttempts, "attempts for each record")
	flags.DurationVar(&cfg.Backoff, "backoff", simulator.DefaultKafkaBackoff, "wait before the second attempt")
	flags.DurationVar(&cfg.Timeout, "timeout", simulator.DefaultKafkaTimeout, "limit of one attempt")
	dataDir := flags.String("data-dir", "data", "data root, only read")
	manifestDir := flags.String("manifest-dir", "", "existing directory for {snapshot_id}.json (required)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	err := sel.Validate()
	switch {
	case err != nil:
	case flags.NArg() > 0:
		err = errors.New("unexpected argument")
	case *mode != modeIncremental && *mode != modeSimulation:
		err = errors.New("--mode must be incremental or simulation")
	case opts.QueueSize < 1:
		err = errors.New("--queue must be positive")
	case *manifestDir == "":
		err = errors.New("--manifest-dir is required")
	default:
		err = simulator.ValidateSpeed(opts.Speed)
	}
	var sink *simulator.KafkaSink
	if err == nil {
		sink, err = simulator.NewKafkaSink(cfg)
	}
	if err != nil {
		fmt.Fprintln(stderr, "publisher:", err)
		return 2
	}
	defer sink.Close()

	report, err := publish(ctx, *mode, sel, *dataDir, *manifestDir, sink, opts)
	if report.Status != "" {
		if printErr := json.NewEncoder(stdout).Encode(report); err == nil {
			err = printErr
		}
	}
	if err != nil {
		fmt.Fprintln(stderr, "publisher:", err)
		return 1
	}
	return 0
}

func publish(ctx context.Context, mode string, sel simulator.Selection, dataDir, manifestDir string, sink simulator.Sink, opts simulator.Options) (simulator.Report, error) {
	in, err := simulator.LoadBronze(dataDir, sel)
	if err != nil {
		return simulator.Report{}, err
	}
	if err := freeze(manifestDir, in.Manifest()); err != nil {
		return simulator.Report{}, err
	}
	if mode == modeIncremental {
		return simulator.PublishNew(ctx, in, sink, opts)
	}
	return simulator.Run(ctx, in, sink, opts)
}

// freeze stores the manifest before the first record refers to it. A manifest
// that exists is never changed.
func freeze(dir string, manifest simulator.Manifest) error {
	raw, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	path := filepath.Join(dir, manifest.SnapshotID+".json")
	stored, err := os.ReadFile(path)
	if err == nil {
		if !bytes.Equal(stored, raw) {
			return errors.New("another manifest with this snapshot ID exists")
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return storage.WriteFile(path, raw)
}
