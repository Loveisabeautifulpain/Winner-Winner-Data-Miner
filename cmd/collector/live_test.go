package main

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

const (
	fakeKey          = "synthetic-key-123"
	matchFixture     = `{"data":{"type":"match","id":"m1","relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/m1?sig=SECRET"}}]}`
	telemetryFixture = `[{"_T":"LogMatchStart","_D":"2026-12-01T00:00:00Z"}]`
)

// mockTransport answers by full URL and fails on anything else.
type mockTransport struct {
	bodies   map[string]string
	status   int
	mu       sync.Mutex // collect sends requests from several workers
	requests []*http.Request
}

func (m *mockTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	m.mu.Lock()
	m.requests = append(m.requests, req)
	m.mu.Unlock()
	body, ok := m.bodies[req.URL.String()]
	if !ok {
		return nil, errors.New("unexpected URL")
	}
	status := m.status
	if status == 0 {
		status = http.StatusOK
	}
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
}

func runMock(m *mockTransport, key string, args ...string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = runWith(args, &out, &errOut, deps{
		now:       fixedNow,
		transport: m,
		getenv: func(name string) string {
			if name == apiKeyEnv {
				return key
			}
			return ""
		},
	})
	return code, out.String(), errOut.String()
}

func TestDiscoverLiveWritesSnapshot(t *testing.T) {
	const filtered = "https://api.pubg.com/shards/steam/samples?filter%5BcreatedAt-start%5D=2026-12-20T00%3A00%3A00Z"
	for name, tt := range map[string]struct {
		url   string
		extra []string
	}{
		"latest":           {"https://api.pubg.com/shards/steam/samples", nil},
		"filter in UTC":    {filtered, []string{"--created-at-start", "2026-12-20T00:00:00Z"}},
		"filter converted": {filtered, []string{"--created-at-start", "2026-12-20T07:00:00+07:00"}},
	} {
		t.Run(name, func(t *testing.T) {
			data := t.TempDir()
			m := &mockTransport{bodies: map[string]string{tt.url: samplesFixture}}
			args := append([]string{"discover", "--live", "--shard", "steam", "--data-dir", data, "--run-id", "demo"}, tt.extra...)
			code, stdout, stderr := runMock(m, fakeKey, args...)
			if code != exitOK {
				t.Fatalf("exit %d: %s", code, stderr)
			}
			if len(m.requests) != 1 || m.requests[0].Header.Get("Authorization") != "Bearer "+fakeKey {
				t.Fatalf("want one authorized request, got %d", len(m.requests))
			}
			got, err := os.ReadFile(filepath.Join(data, "runs", "demo", "ids.jsonl"))
			if err != nil || strings.Count(string(got), `"source":"samples_api"`) != 2 {
				t.Fatalf("snapshot (%v):\n%s", err, got)
			}
			if strings.Contains(stdout+stderr+string(got), fakeKey) {
				t.Error("key leaked")
			}
		})
	}
}

func TestDiscoverLiveRejectsBeforeRequest(t *testing.T) {
	for name, tt := range map[string]struct {
		key   string
		extra []string
		want  int
	}{
		"no key":                {"", []string{"--live"}, exitError},
		"malformed key":         {fakeKey + "\n", []string{"--live"}, exitError},
		"with input":            {fakeKey, []string{"--live", "--input", "x"}, exitUsage},
		"with ids":              {fakeKey, []string{"--live", "--ids", "x"}, exitUsage},
		"live disabled":         {fakeKey, []string{"--live=false"}, exitUsage},
		"filter without live":   {fakeKey, []string{"--ids", "x", "--created-at-start", "2026-12-20T00:00:00Z"}, exitUsage},
		"filter not a time":     {fakeKey, []string{"--live", "--created-at-start", "yesterday"}, exitUsage},
		"filter empty":          {fakeKey, []string{"--live", "--created-at-start="}, exitUsage},
		"filter too recent":     {fakeKey, []string{"--live", "--created-at-start", "2026-12-23T00:00:01Z"}, exitUsage},
		"filter out of history": {fakeKey, []string{"--live", "--created-at-start", "2026-12-09T23:59:59Z"}, exitUsage},
	} {
		t.Run(name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "data")
			m := &mockTransport{}
			args := append([]string{"discover", "--shard", "steam", "--data-dir", data, "--run-id", "demo"}, tt.extra...)
			code, stdout, stderr := runMock(m, tt.key, args...)
			if code != tt.want || stderr == "" {
				t.Errorf("exit %d, want %d; stderr %q", code, tt.want, stderr)
			}
			if len(m.requests) != 0 {
				t.Error("sent a request")
			}
			if strings.Contains(stdout+stderr, fakeKey) {
				t.Error("key leaked")
			}
			if _, err := os.Stat(data); !os.IsNotExist(err) {
				t.Errorf("wrote files (%v)", err)
			}
		})
	}
}

func TestDiscoverLiveFailureWritesNothing(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	m := &mockTransport{status: http.StatusUnauthorized, bodies: map[string]string{"https://api.pubg.com/shards/steam/samples": fakeKey}}
	code, stdout, stderr := runMock(m, fakeKey, "discover", "--live", "--shard", "steam", "--data-dir", data, "--run-id", "demo")
	if code != exitError || !strings.Contains(stderr, "unauthorized") || strings.Contains(stdout+stderr, fakeKey) {
		t.Errorf("exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	if _, err := os.Stat(data); !os.IsNotExist(err) {
		t.Errorf("wrote files (%v)", err)
	}
}

// CR-002-01 and CR-002-02: response values reach neither files nor output.
func TestDiscoverLiveHidesResponseValues(t *testing.T) {
	const secretURL = "https://example.invalid/x?sig=QUERYSECRET"
	for name, tt := range map[string]struct{ item, field string }{
		"id is the key":       {`{"type":"match","id":"` + fakeKey + `"}`, "id"},
		"id contains the key": {`{"type":"match","id":"a-` + fakeKey + `-b"}`, "id"},
		"id is a URL":         {`{"type":"match","id":"` + secretURL + `"}`, "id"},
		"type is the key":     {`{"type":"` + fakeKey + `","id":"m2"}`, "type"},
		"type is a URL":       {`{"type":"` + secretURL + `","id":"m2"}`, "type"},
	} {
		t.Run(name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "data")
			body := `{"data":{"relationships":{"matches":{"data":[{"type":"match","id":"m1"},` + tt.item + `]}}}}`
			m := &mockTransport{bodies: map[string]string{"https://api.pubg.com/shards/steam/samples": body}}
			code, stdout, stderr := runMock(m, fakeKey, "discover", "--live", "--shard", "steam", "--data-dir", data, "--run-id", "demo")
			if code != exitError || !strings.Contains(stderr, "samples: invalid_schema: matches.data[1]: "+tt.field) {
				t.Errorf("exit %d, stderr %q", code, stderr)
			}
			for _, secret := range []string{fakeKey, "QUERYSECRET", "example.invalid"} {
				if strings.Contains(stdout+stderr, secret) {
					t.Errorf("%q leaked: stdout %q, stderr %q", secret, stdout, stderr)
				}
			}
			if _, err := os.Stat(data); !os.IsNotExist(err) {
				t.Errorf("wrote files (%v)", err)
			}
		})
	}
}

func TestDiscoverLiveChecksRunBeforeRequest(t *testing.T) {
	data := t.TempDir()
	if err := os.MkdirAll(filepath.Join(data, "runs", "demo"), 0o755); err != nil {
		t.Fatal(err)
	}
	m := &mockTransport{}
	code, _, stderr := runMock(m, fakeKey, "discover", "--live", "--shard", "steam", "--data-dir", data, "--run-id", "demo")
	if code != exitError || !strings.Contains(stderr, "already exists") || len(m.requests) != 0 {
		t.Errorf("exit %d, %d requests, stderr %q", code, len(m.requests), stderr)
	}
}

func TestCollectCommand(t *testing.T) {
	data := t.TempDir()
	if code, stderr := runCLI("discover", "--shard", "steam", "--ids", writeInput(t, "m1\nm2\n"), "--data-dir", data, "--run-id", "demo"); code != exitOK {
		t.Fatal(stderr)
	}
	m := &mockTransport{bodies: map[string]string{
		"https://api.pubg.com/shards/steam/matches/m1": matchFixture,
		"https://api.pubg.com/shards/steam/matches/m2": matchFixture, // wrong ID
		"https://example.invalid/m1?sig=SECRET":        telemetryFixture,
	}}
	args := []string{"collect", "--snapshot", filepath.Join(data, "runs", "demo", "ids.jsonl"), "--data-dir", data, "--run-id", "demo"}
	code, stdout, stderr := runMock(m, "", args...)
	if code != exitError || !strings.Contains(stdout, "1 complete, 1 failed") || !strings.Contains(stderr, "steam/m2: match: match_id_mismatch") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	if strings.Contains(stdout+stderr, "SECRET") {
		t.Error("signed URL leaked")
	}
	for path, want := range map[string]string{"matches": matchFixture, "telemetry": telemetryFixture} {
		got, err := os.ReadFile(filepath.Join(data, "bronze", path, "steam", "m1.json"))
		if err != nil || string(got) != want {
			t.Errorf("%s: %v, got %q", path, err, got)
		}
	}
	sent := len(m.requests)
	if code, _, stderr := runMock(m, "", args...); code != exitError || !strings.Contains(stderr, "already has results") || len(m.requests) != sent {
		t.Errorf("second run: exit %d, stderr %q", code, stderr)
	}
}

// CR-002-05: a rejected input file is described without quoting its values.
func TestRejectedInputHidesValues(t *testing.T) {
	const (
		secretURL = "https://example.invalid/m1?sig=QUERYSECRET"
		good      = `{"shard":"steam","match_id":"m1","source":"ids_file","discovered_at":"2026-12-24T00:00:00Z"}`
	)
	snapshot := func(old string) string {
		return good + "\n" + strings.Replace(good, old, secretURL, 1) + "\n"
	}
	for name, tt := range map[string]struct {
		command []string
		input   string
		want    string
	}{
		"shard":         {[]string{"collect", "--snapshot"}, snapshot("steam"), "line 2: shard contains"},
		"match_id":      {[]string{"collect", "--snapshot"}, snapshot("m1"), "line 2: match_id contains"},
		"discovered_at": {[]string{"collect", "--snapshot"}, snapshot("2026-12-24T00:00:00Z"), "line 2: discovered_at is not"},
		"not JSON":      {[]string{"collect", "--snapshot"}, good + "\n" + secretURL + "\n", "line 2: invalid JSON"},
		"ids file":      {[]string{"discover", "--shard", "steam", "--ids"}, "m1\n" + secretURL + "\n", "line 2: match ID contains"},
	} {
		t.Run(name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "data")
			m := &mockTransport{}
			args := append(tt.command, writeInput(t, tt.input), "--data-dir", data, "--run-id", "demo")
			code, stdout, stderr := runMock(m, "", args...)
			if code != exitError || !strings.Contains(stderr, tt.want) {
				t.Errorf("exit %d, stderr %q, want %q", code, stderr, tt.want)
			}
			for _, secret := range []string{"QUERYSECRET", "example.invalid"} {
				if strings.Contains(stdout+stderr, secret) {
					t.Errorf("%q leaked: stdout %q, stderr %q", secret, stdout, stderr)
				}
			}
			if len(m.requests) != 0 {
				t.Errorf("sent %d requests", len(m.requests))
			}
			if _, err := os.Stat(data); !os.IsNotExist(err) {
				t.Errorf("wrote files (%v)", err)
			}
		})
	}
}

func TestCollectRejectsBadArguments(t *testing.T) {
	bad := writeInput(t, "{\n")
	for name, tt := range map[string]struct {
		args []string
		want int
	}{
		"no snapshot":      {[]string{"--run-id", "demo"}, exitUsage},
		"no run ID":        {[]string{"--snapshot", bad}, exitUsage},
		"unsafe run ID":    {[]string{"--snapshot", bad, "--run-id", "../demo"}, exitUsage},
		"zero limit":       {[]string{"--snapshot", bad, "--run-id", "demo", "--max-body-bytes", "0"}, exitUsage},
		"zero workers":     {[]string{"--snapshot", bad, "--run-id", "demo", "--workers", "0"}, exitUsage},
		"negative timeout": {[]string{"--snapshot", bad, "--run-id", "demo", "--timeout", "-1s"}, exitUsage},
		"extra argument":   {[]string{"--snapshot", bad, "--run-id", "demo", "x"}, exitUsage},
		"missing snapshot": {[]string{"--snapshot", bad + ".missing", "--run-id", "demo"}, exitError},
		"bad snapshot":     {[]string{"--snapshot", bad, "--run-id", "demo"}, exitError},
	} {
		t.Run(name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "data")
			m := &mockTransport{}
			code, _, stderr := runMock(m, "", append([]string{"collect", "--data-dir", data}, tt.args...)...)
			if code != tt.want || stderr == "" || len(m.requests) != 0 {
				t.Errorf("exit %d, want %d; %d requests; stderr %q", code, tt.want, len(m.requests), stderr)
			}
			if _, err := os.Stat(data); !os.IsNotExist(err) {
				t.Errorf("wrote files (%v)", err)
			}
		})
	}
}
