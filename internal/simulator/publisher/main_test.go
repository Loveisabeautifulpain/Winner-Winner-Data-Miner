package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/simulator"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

func putPair(t *testing.T, dir string) {
	t.Helper()
	store := storage.New(dir)
	if err := store.Prepare("steam"); err != nil {
		t.Fatal(err)
	}
	match := []byte(`{"data":{"type":"match","id":"m1"}}`)
	telemetry := []byte(`[{"_T":"LogMatchEnd","_D":"2026-12-01T00:00:00Z"}]`)
	m, tel := storage.DigestOf(match), storage.DigestOf(telemetry)
	err := store.Publish(match, telemetry, storage.Manifest{
		SchemaVersion: storage.SchemaVersion, Shard: "steam", MatchID: "m1", FetchedAt: time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC),
		MatchBytes: m.Bytes, TelemetryBytes: tel.Bytes, MatchSHA256: m.SHA256, TelemetrySHA256: tel.SHA256,
		TelemetryVerification: storage.VerifiedByAssetLink, Status: storage.StatusComplete,
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestBrokerDownIsReportedAfterTheManifestIsFrozen(t *testing.T) {
	data, manifests := t.TempDir(), t.TempDir()
	putPair(t, data)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close() // nobody listens there now
	args := []string{"--mode", "incremental", "--match-id", "m1", "--data-dir", data, "--manifest-dir", manifests,
		"--broker", address, "--attempts", "2", "--backoff", "1ms"}
	for i := 0; i < 2; i++ { // the same manifest is accepted again
		var stdout, stderr bytes.Buffer
		if code := run(context.Background(), args, &stdout, &stderr); code != 1 {
			t.Fatalf("exit %d, stderr %s", code, &stderr)
		}
		var report simulator.Report
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if report.Status != simulator.StatusFailed || report.FailedEventIndex == nil || *report.FailedEventIndex != 0 {
			t.Errorf("report = %+v", report)
		}
		if _, err := os.Stat(filepath.Join(manifests, report.SnapshotID+".json")); err != nil {
			t.Error(err)
		}
		if i == 1 {
			if err := os.WriteFile(filepath.Join(manifests, report.SnapshotID+".json"), []byte("{}"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), args, &stdout, &stderr); code != 1 || stdout.Len() != 0 {
		t.Errorf("another manifest: exit %d, stdout %s", code, &stdout)
	}
}

func TestUsage(t *testing.T) {
	valid := []string{"--mode", "simulation", "--match-id", "m1", "--manifest-dir", "x"}
	for _, extra := range [][]string{
		{"--mode", "other"}, {"--match-id", "../m1"}, {"--manifest-dir", ""}, {"--queue", "0"},
		{"--speed", "0"}, {"--broker", "localhost"}, {"--attempts", "-1"}, {"rest"}, {"--unknown"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(context.Background(), append(valid[:len(valid):len(valid)], extra...), &stdout, &stderr); code != 2 {
			t.Errorf("%v: exit %d", extra, code)
		}
	}
}
