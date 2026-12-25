package discovery

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestParseSnapshotRoundTrip(t *testing.T) {
	want := BuildRecords("steam", SourceSamplesAPI, []string{"m1", "m2"}, time.Date(2026, 12, 24, 0, 0, 0, 5, time.UTC))
	path, err := WriteSnapshot(t.TempDir(), "demo", want)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := ParseSnapshot(raw); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v (%v), want %+v", got, err, want)
	}
	if got, err := ParseSnapshot(nil); err != nil || len(got) != 0 {
		t.Fatalf("empty snapshot: got %+v, %v", got, err)
	}
}

func TestParseSnapshotRejectsBadLine(t *testing.T) {
	const good = `{"shard":"steam","match_id":"m1","source":"ids_file","discovered_at":"2026-12-24T00:00:00Z"}`
	for name, bad := range map[string]string{
		"not JSON":         `m2`,
		"truncated":        good[:40],
		"two objects":      good + good,
		"null":             `null`,
		"unsafe shard":     strings.Replace(good, "steam", "../steam", 1),
		"unsafe match ID":  strings.Replace(good, "m1", "../m1", 1),
		"miscased ID":      strings.Replace(good, "match_id", "Match_ID", 1),
		"empty source":     strings.Replace(good, "ids_file", "", 1),
		"bad timestamp":    strings.Replace(good, "2026-12-24T00:00:00Z", "yesterday", 1),
		"missing discover": `{"shard":"steam","match_id":"m1","source":"ids_file"}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParseSnapshot([]byte(good + "\n\n" + bad + "\n"))
			if err == nil || !strings.Contains(err.Error(), "line 3") {
				t.Errorf("err = %v, want one naming line 3", err)
			}
		})
	}
}
