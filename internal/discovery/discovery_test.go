package discovery

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestValidateComponent(t *testing.T) {
	for _, v := range []string{"m1", "steam", "A-b_9", "0f3c2a5e-1111-4222-8333-abcdefabcdef"} {
		if err := ValidateComponent("id", v); err != nil {
			t.Errorf("%q rejected: %v", v, err)
		}
	}
	for _, v := range []string{"", ".", "..", "../x", "a/b", `a\b`, "/abs", "a b", "a.json", "C:x", "a\x00", "trận", "\ufeffm1", "\xff"} {
		if err := ValidateComponent("id", v); err == nil {
			t.Errorf("%q accepted", v)
		}
	}
}

func TestParseSamples(t *testing.T) {
	wrap := func(matches string) string {
		return `{"data":{"type":"sample","relationships":{"matches":` + matches + `}}}`
	}
	tests := []struct {
		name, in string
		want     []string
		wantErr  bool
	}{
		{name: "order and duplicates kept", in: wrap(`{"data":[{"type":"match","id":"m2"},{"type":"match","id":"m1"},{"type":"match","id":"m2"}]}`), want: []string{"m2", "m1", "m2"}},
		{name: "empty array", in: wrap(`{"data":[]}`), want: []string{}},
		{name: "empty input", in: ``, wantErr: true},
		{name: "truncated", in: `{"data":{`, wantErr: true},
		{name: "trailing data", in: wrap(`{"data":[]}`) + `{}`, wantErr: true},
		{name: "null document", in: `null`, wantErr: true},
		{name: "missing matches", in: `{"data":{"relationships":{}}}`, wantErr: true},
		{name: "missing matches data", in: wrap(`{}`), wantErr: true},
		{name: "null matches data", in: wrap(`{"data":null}`), wantErr: true},
		{name: "matches data not an array", in: wrap(`{"data":{}}`), wantErr: true},
		{name: "wrong type", in: wrap(`{"data":[{"type":"asset","id":"m1"}]}`), wantErr: true},
		{name: "missing id", in: wrap(`{"data":[{"type":"match"}]}`), wantErr: true},
		{name: "numeric id", in: wrap(`{"data":[{"type":"match","id":1}]}`), wantErr: true},
		{name: "traversal after valid id", in: wrap(`{"data":[{"type":"match","id":"m1"},{"type":"match","id":"../m2"}]}`), wantErr: true},
		{name: "null relationships", in: `{"data":{"relationships":null}}`, wantErr: true},
		{name: "relationships not an object", in: `{"data":{"relationships":[]}}`, wantErr: true},
		{name: "null match", in: wrap(`{"data":[null]}`), wantErr: true},
		{name: "null id", in: wrap(`{"data":[{"type":"match","id":null}]}`), wantErr: true},
		{name: "miscased outer data", in: `{"Data":{"relationships":{"matches":{"data":[]}}}}`, wantErr: true},
		{name: "miscased relationships", in: `{"data":{"Relationships":{"matches":{"data":[]}}}}`, wantErr: true},
		{name: "miscased matches", in: `{"data":{"relationships":{"MATCHES":{"data":[]}}}}`, wantErr: true},
		{name: "miscased matches data", in: wrap(`{"DATA":[]}`), wantErr: true},
		{name: "uppercase ID only", in: wrap(`{"data":[{"type":"match","ID":"m1"}]}`), wantErr: true},
		{name: "uppercase TYPE only", in: wrap(`{"data":[{"TYPE":"match","id":"m1"}]}`), wantErr: true},
		{name: "id then conflicting ID", in: wrap(`{"data":[{"type":"match","id":"m1","ID":"m2"}]}`), want: []string{"m1"}},
		{name: "conflicting ID then id", in: wrap(`{"data":[{"ID":"m2","type":"match","id":"m1"}]}`), want: []string{"m1"}},
		{name: "conflicting TYPE ignored", in: wrap(`{"data":[{"type":"match","TYPE":"asset","id":"m1"}]}`), want: []string{"m1"}},
		{name: "conflicting structural fields ignored", in: `{"DATA":1,"data":{"RELATIONSHIPS":null,"relationships":{"Matches":[],"matches":{"data":[{"type":"match","id":"m1"}],"Data":[]}}}}`, want: []string{"m1"}},
		{name: "extra fields", in: `{"links":{"self":"x"},"meta":{},"data":{"id":"s","attributes":{"createdAt":"t"},"relationships":{"assets":{},"matches":{"links":{},"meta":null,"data":[{"type":"match","id":"m1","meta":{"n":1},"attributes":[]}]}}}}`, want: []string{"m1"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseSamples([]byte(tt.in))
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestParseIDs(t *testing.T) {
	got, err := ParseIDs([]byte("\n  m2 \r\n\t\nm1\nm2"))
	if err != nil || !reflect.DeepEqual(got, []string{"m2", "m1", "m2"}) {
		t.Fatalf("got %v, %v", got, err)
	}
	if got, err := ParseIDs(nil); err != nil || len(got) != 0 {
		t.Fatalf("empty file: got %v, %v", got, err)
	}
	if _, err := ParseIDs([]byte("m1\n\n../m2\n")); err == nil || !strings.Contains(err.Error(), "line 3") {
		t.Fatalf("want error naming line 3, got %v", err)
	}
}

func TestBuildRecordsDedupsInOrderAndUsesUTC(t *testing.T) {
	local := time.Date(2026, 12, 24, 7, 0, 0, 5, time.FixedZone("ICT", 7*3600))
	got := BuildRecords("steam", SourceIDsFile, []string{"m2", "m1", "m2"}, local)
	at := time.Date(2026, 12, 24, 0, 0, 0, 5, time.UTC)
	want := []Record{{"steam", "m2", SourceIDsFile, at}, {"steam", "m1", SourceIDsFile, at}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestWriteSnapshotRejectsUnsafeNames(t *testing.T) {
	root := t.TempDir()
	data := filepath.Join(root, "data")
	good := Record{Shard: "steam", MatchID: "m1"}
	for _, tt := range []struct {
		runID string
		rec   Record
	}{
		{"../escape", good},
		{"ok", Record{Shard: "../steam", MatchID: "m1"}},
		{"ok", Record{Shard: "steam", MatchID: "a/b"}},
	} {
		if _, err := WriteSnapshot(data, tt.runID, []Record{tt.rec}); err == nil {
			t.Errorf("%+v accepted", tt)
		}
	}
	if entries, _ := os.ReadDir(root); len(entries) != 0 {
		t.Fatalf("rejected input left files: %v", entries)
	}
}

func TestWriteSnapshotKeepsExistingEmptyRunDir(t *testing.T) {
	data := t.TempDir()
	runDir := filepath.Join(data, "runs", "demo")
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := WriteSnapshot(data, "demo", nil); !errors.Is(err, ErrRunExists) {
		t.Fatalf("err = %v, want ErrRunExists", err)
	}
	if entries, _ := os.ReadDir(runDir); len(entries) != 0 {
		t.Fatalf("existing run modified: %v", entries)
	}
}

func TestWriteSnapshotConcurrentSameRunHasOneWinner(t *testing.T) {
	data := t.TempDir()
	const writers = 16
	errs := make([]error, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, errs[i] = WriteSnapshot(data, "demo", []Record{{Shard: "steam", MatchID: "m1"}})
		}()
	}
	close(start)
	wg.Wait()

	wins := 0
	for _, err := range errs {
		if err == nil {
			wins++
		} else if !errors.Is(err, ErrRunExists) {
			t.Errorf("unexpected error: %v", err)
		}
	}
	if wins != 1 {
		t.Errorf("wins = %d, want 1", wins)
	}
	entries, err := os.ReadDir(filepath.Join(data, "runs"))
	if err != nil || len(entries) != 1 {
		t.Errorf("runs holds %v (%v), want only demo", entries, err)
	}
}
