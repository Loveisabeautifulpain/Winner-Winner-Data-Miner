package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/collector"
)

func writeSnapshot(t *testing.T, data string, ids ...string) string {
	t.Helper()
	if code, stderr := runCLI("discover", "--shard", "steam", "--ids", writeInput(t, strings.Join(ids, "\n")), "--data-dir", data, "--run-id", "snapshot"); code != exitOK {
		t.Fatal(stderr)
	}
	return filepath.Join(data, "runs", "snapshot", "ids.jsonl")
}

func readSummary(t *testing.T, data, runID string) (s collector.Summary) {
	t.Helper()
	raw, err := os.ReadFile(collector.SummaryPath(data, runID))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestCollectRerunSendsNothing(t *testing.T) {
	data := t.TempDir()
	snapshot := writeSnapshot(t, data, "m1")
	m := &mockTransport{bodies: map[string]string{
		"https://api.pubg.com/shards/steam/matches/m1": matchFixture,
		"https://example.invalid/m1?sig=SECRET":        telemetryFixture,
	}}
	args := []string{"collect", "--snapshot", snapshot, "--data-dir", data, "--workers", "3", "--timeout", "90s", "--run-id"}
	if code, stdout, stderr := runMock(m, fakeKey, append(args, "r1")...); code != exitOK || !strings.Contains(stdout, "1 complete, 0 failed, 0 skipped, 0 pending") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	if s := readSummary(t, data, "r1"); s.Config.Workers != 3 || s.Config.TimeoutMS != 90000 || s.Version == "" {
		t.Errorf("summary %+v", s)
	}
	sent := len(m.requests)
	if code, stdout, stderr := runMock(m, fakeKey, append(args, "r2")...); code != exitOK || !strings.Contains(stdout, "0 complete, 0 failed, 1 skipped, 0 pending") {
		t.Errorf("exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	if len(m.requests) != sent {
		t.Errorf("rerun sent %d requests", len(m.requests)-sent)
	}
	for _, req := range m.requests {
		if req.Header.Get("Authorization") != "" {
			t.Error("key sent by collect")
		}
	}
}

// cancelingClock cancels the run at the first wait.
type cancelingClock struct {
	replayClock
	cancel context.CancelFunc
}

func (c *cancelingClock) Sleep(ctx context.Context, d time.Duration) error {
	c.cancel()
	return c.replayClock.Sleep(ctx, d)
}

func TestCollectCanceledExitsNonzero(t *testing.T) {
	data := t.TempDir()
	snapshot := writeSnapshot(t, data, "m1", "m2")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &mockTransport{status: http.StatusServiceUnavailable, bodies: map[string]string{
		"https://api.pubg.com/shards/steam/matches/m1": "",
		"https://api.pubg.com/shards/steam/matches/m2": "",
	}}
	var stdout, stderr bytes.Buffer
	code := runWith([]string{"collect", "--snapshot", snapshot, "--data-dir", data, "--run-id", "r1"}, &stdout, &stderr,
		deps{ctx: ctx, now: fixedNow, getenv: func(string) string { return "" }, transport: m, clock: &cancelingClock{replayClock{now: fixedNow()}, cancel}})
	if code != exitError || !strings.Contains(stdout.String(), "2 pending") {
		t.Errorf("exit %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
	}
	if s := readSummary(t, data, "r1"); s.Pending != 2 || s.UniqueIDs != 2 || s.Attempted != 0 {
		t.Errorf("summary %+v", s)
	}
}

// unsyncedResults never reaches the disk.
type unsyncedResults struct{ *os.File }

func (unsyncedResults) Sync() error { return errors.New("synthetic disk failure") }

func TestCollectUnsavedResultsExitNonzero(t *testing.T) {
	data := t.TempDir()
	snapshot := writeSnapshot(t, data, "m1")
	m := &mockTransport{bodies: map[string]string{
		"https://api.pubg.com/shards/steam/matches/m1": matchFixture,
		"https://example.invalid/m1?sig=SECRET":        telemetryFixture,
	}}
	var stdout, stderr bytes.Buffer
	code := runWith([]string{"collect", "--snapshot", snapshot, "--data-dir", data, "--run-id", "r1"}, &stdout, &stderr,
		deps{now: fixedNow, getenv: func(string) string { return "" }, transport: m, clock: &replayClock{now: fixedNow()},
			createResults: func(path string) (collector.ResultsFile, error) {
				file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
				if err != nil {
					return nil, err
				}
				return unsyncedResults{file}, nil
			}})
	if code != exitError || !strings.Contains(stdout.String(), "0 complete, 0 failed, 0 skipped, 1 pending") || !strings.Contains(stderr.String(), "write results") {
		t.Errorf("exit %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
	}
	if s := readSummary(t, data, "r1"); s.Pending != 1 || s.Complete != 0 || s.UniqueIDs != 1 {
		t.Errorf("summary %+v", s)
	}
	if raw, err := os.ReadFile(filepath.Join(data, "runs", "r1", "results.jsonl")); err != nil || len(raw) != 0 {
		t.Errorf("results.jsonl has %d bytes (%v), want none", len(raw), err)
	}
}

func TestDiscoverLiveRetries(t *testing.T) {
	data := t.TempDir()
	m := &mockTransport{status: http.StatusServiceUnavailable, bodies: map[string]string{"https://api.pubg.com/shards/steam/samples": fakeKey}}
	clock := &replayClock{now: fixedNow()}
	var stdout, stderr bytes.Buffer
	code := runWith([]string{"discover", "--live", "--shard", "steam", "--data-dir", data, "--run-id", "r1"}, &stdout, &stderr,
		deps{now: fixedNow, getenv: func(string) string { return fakeKey }, transport: m, clock: clock})
	if code != exitError || len(m.requests) != 3 || !strings.Contains(stderr.String(), "http_503") {
		t.Errorf("exit %d, %d requests, stderr %q", code, len(m.requests), stderr.String())
	}
	if waited := clock.Now().Sub(fixedNow()); waited < 3*time.Second || waited > 4*time.Second {
		t.Errorf("waited %v, want 1s and 2s with up to 500ms jitter each", waited)
	}
	if strings.Contains(stdout.String()+stderr.String(), fakeKey) {
		t.Error("key leaked")
	}
}
