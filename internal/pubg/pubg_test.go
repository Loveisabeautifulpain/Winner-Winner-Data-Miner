package pubg

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
)

const (
	key        = "synthetic-key-123"
	samplesURL = "https://api.pubg.com/shards/steam/samples"
	matchURL   = "https://api.pubg.com/shards/steam/matches/m1"
	assetURL   = "https://example.invalid/m1"

	samplesBody   = `{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","id":"m1"},{"type":"match","id":"m2"}]}}}}`
	matchBody     = `{"data":{"type":"match","id":"m1","attributes":{"gameMode":"squad-fpp","mapName":"Example"},"relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"other","attributes":{"URL":"https://example.invalid/wrong"}},{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/m1"}}]}`
	telemetryBody = `[{"_T":"LogPlayerTakeDamage","_D":"2026-12-01T00:00:00Z","damage":10}]`
)

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func respond(status int, body string, headers ...string) *http.Response {
	h := http.Header{}
	for i := 0; i+1 < len(headers); i += 2 {
		h.Set(headers[i], headers[i+1])
	}
	return &http.Response{StatusCode: status, Header: h, ContentLength: -1, Body: io.NopCloser(strings.NewReader(body))}
}

func always(resp func() *http.Response) Options {
	return Options{Transport: roundTripper(func(*http.Request) (*http.Response, error) { return resp(), nil })}
}

func ok(body string, headers ...string) Options {
	return always(func() *http.Response { return respond(http.StatusOK, body, headers...) })
}

func gz(t *testing.T, body string) string {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write([]byte(body)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

func wantReason(t *testing.T, err error, stage, reason string) {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) || e.Stage != stage || e.Reason != reason {
		t.Errorf("err = %v, want %s: %s", err, stage, reason)
	}
}

func samples(t *testing.T, opts Options) ([]string, error) {
	t.Helper()
	c, err := NewSamplesClient(key, opts)
	if err != nil {
		t.Fatal(err)
	}
	return c.MatchIDs(context.Background(), "steam", time.Time{})
}

func TestSamplesRequest(t *testing.T) {
	var got *http.Request
	opts := Options{Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
		got = req
		return respond(http.StatusOK, samplesBody), nil
	})}
	c, err := NewSamplesClient(key, opts)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 20, 7, 0, 0, 0, time.FixedZone("ICT", 7*3600))
	for _, tt := range []struct {
		at     time.Time
		filter string
	}{{time.Time{}, ""}, {at, "2026-12-20T00:00:00Z"}} {
		ids, err := c.MatchIDs(context.Background(), "steam", tt.at)
		if err != nil || !reflect.DeepEqual(ids, []string{"m1", "m1", "m2"}) {
			t.Fatalf("ids %v, err %v", ids, err)
		}
		query := got.URL.Query()
		base := *got.URL
		base.RawQuery = ""
		if got.Method != http.MethodGet || base.String() != samplesURL || query.Get("filter[createdAt-start]") != tt.filter || query.Has("filter[createdAt-start]") != (tt.filter != "") {
			t.Errorf("%s %s, want filter %q", got.Method, got.URL, tt.filter)
		}
		if got.Header.Get("Accept") != "application/vnd.api+json" || got.Header.Get("Authorization") != "Bearer "+key {
			t.Errorf("headers %v", got.Header)
		}
	}
}

func TestSamplesFailures(t *testing.T) {
	status := func(code int, headers ...string) Options {
		return always(func() *http.Response { return respond(code, "Bearer "+key, headers...) })
	}
	for name, tt := range map[string]struct {
		opts   Options
		reason string
	}{
		"401":           {status(401), ReasonUnauthorized},
		"403":           {status(403), ReasonUnauthorized},
		"404":           {status(404), "http_404"},
		"429":           {status(429), ReasonRateLimited},
		"503":           {status(503), "http_503"},
		"not JSON":      {ok(key), ReasonInvalidJSON},
		"echoed key":    {ok(`{"data":{"relationships":{"matches":{"data":[{"type":"` + key + `","id":"m1"}]}}}}`), ReasonInvalidSchema},
		"other shard":   {ok(`{"data":{"attributes":{"shardId":"kakao"},"relationships":{"matches":{"data":[]}}}}`), ReasonShardMismatch},
		"numeric shard": {ok(`{"data":{"attributes":{"shardId":1},"relationships":{"matches":{"data":[]}}}}`), ReasonShardMismatch},
		"transport": {Options{Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
			return nil, errors.New("failed with " + req.Header.Get("Authorization"))
		})}, ReasonNetwork},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := samples(t, tt.opts)
			wantReason(t, err, StageSamples, tt.reason)
			if err != nil && strings.Contains(err.Error(), key) {
				t.Errorf("key leaked: %v", err)
			}
		})
	}
	if _, err := samples(t, ok(`{"data":{"attributes":{"shardId":"steam"},"relationships":{"matches":{"data":[]}}}}`)); err != nil {
		t.Errorf("matching shard rejected: %v", err)
	}
}

func TestResponseHooks(t *testing.T) {
	now := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	for name, tt := range map[string]struct {
		opts Options
		want []string
	}{
		"200":       {ok(samplesBody, "X-Test", "a"), []string{"response a"}},
		"bad body":  {ok("{", "X-Test", "b"), []string{"response b"}},
		"503":       {always(func() *http.Response { return respond(503, "", "X-Test", "c") }), []string{"response c"}},
		"429":       {always(func() *http.Response { return respond(429, "", "X-Test", "d", "Retry-After", "30") }), []string{"limited 30s", "response d"}},
		"transport": {Options{Transport: roundTripper(func(*http.Request) (*http.Response, error) { return nil, errors.New("synthetic") })}, []string{"no response"}},
	} {
		var got []string
		tt.opts.Now = func() time.Time { return now }
		tt.opts.OnRateLimited = func(at time.Time) { got = append(got, "limited "+at.Sub(now).String()) }
		tt.opts.OnResponse = func(h http.Header) {
			if h == nil {
				got = append(got, "no response")
			} else {
				got = append(got, "response "+h.Get("X-Test"))
			}
		}
		_, _ = samples(t, tt.opts) // the errors are covered by TestSamplesFailures
		if !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: %v, want %v", name, got, tt.want)
		}
	}
}

func TestSamplesRefusesRedirects(t *testing.T) {
	for _, target := range []string{"https://example.invalid/x", "https://api.pubg.com/x", "https://cdn.api.pubg.com/x", "/relative"} {
		requests := 0
		_, err := samples(t, Options{Transport: roundTripper(func(*http.Request) (*http.Response, error) {
			requests++
			return respond(http.StatusFound, "", "Location", target), nil
		})})
		wantReason(t, err, StageSamples, ReasonRedirectRefused)
		if requests != 1 {
			t.Errorf("%s: followed redirect", target)
		}
	}
}

func TestNewSamplesClientRejectsBadKey(t *testing.T) {
	for _, bad := range []string{"", " ", key + "\n", key + " x", key + "é"} {
		if _, err := NewSamplesClient(bad, Options{}); err == nil || strings.Contains(err.Error(), key) {
			t.Errorf("key %q: err = %v", bad, err)
		}
	}
}

func TestMatchSelectsReferencedAsset(t *testing.T) {
	c := NewClient(Options{Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
		if req.URL.String() != matchURL || req.Header.Get("Accept") != "application/vnd.api+json" || req.Header.Get("Authorization") != "" {
			t.Errorf("request %s %v", req.URL, req.Header)
		}
		return respond(http.StatusOK, matchBody), nil
	})})
	payload, got, err := c.Match(context.Background(), "steam", "m1")
	if err != nil || got != assetURL || string(payload.Body) != matchBody || payload.DownloadedBytes != int64(len(matchBody)) {
		t.Fatalf("url %q, payload %+v, err %v", got, payload, err)
	}
}

func TestMatchFailures(t *testing.T) {
	replace := func(old, with string) Options {
		if !strings.Contains(matchBody, old) {
			t.Fatalf("fixture lacks %q", old)
		}
		return ok(strings.Replace(matchBody, old, with, 1))
	}
	const a1 = `{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/m1"}}`
	for name, tt := range map[string]struct {
		opts   Options
		reason string
	}{
		"wrong ID":              {replace(`"id":"m1"`, `"id":"m2"`), ReasonIDMismatch},
		"wrong type":            {replace(`"type":"match"`, `"type":"sample"`), ReasonInvalidSchema},
		"wrong shard":           {replace(`"mapName"`, `"shardId":"kakao","mapName"`), ReasonShardMismatch},
		"no relationships":      {replace(`"relationships"`, `"other"`), ReasonAssetMissing},
		"no references":         {replace(`[{"type":"asset","id":"a1"}]`, `[]`), ReasonAssetMissing},
		"no included":           {replace(`"included"`, `"Included"`), ReasonAssetMissing},
		"unresolved reference":  {replace(`"id":"a1"}]`, `"id":"a2"}]`), ReasonAssetMissing},
		"same ID, other type":   {replace(a1, strings.Replace(a1, "asset", "roster", 1)), ReasonAssetMissing},
		"no URL":                {replace(a1, strings.Replace(a1, "URL", "url", 1)), ReasonAssetMissing},
		"two URLs":              {replace(a1, a1+","+strings.Replace(a1, "/m1", "/m1b", 1)), ReasonAssetAmbiguous},
		"http URL":              {replace(a1, strings.Replace(a1, "https:", "http:", 1)), ReasonAssetURLInvalid},
		"URL with credentials":  {replace(a1, strings.Replace(a1, "https://", "https://u:p@", 1)), ReasonAssetURLInvalid},
		"truncated":             {ok(matchBody[:50]), ReasonInvalidJSON},
		"404":                   {always(func() *http.Response { return respond(404, "") }), ReasonUnavailable},
		"403":                   {always(func() *http.Response { return respond(403, "") }), "http_403"},
		"500":                   {always(func() *http.Response { return respond(500, "") }), "http_500"},
		"JSON:API error object": {ok(`{"errors":[{"title":"x"}]}`), ReasonInvalidSchema},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := NewClient(tt.opts).Match(context.Background(), "steam", "m1")
			wantReason(t, err, StageMatch, tt.reason)
		})
	}
	if _, _, err := NewClient(replace(a1, a1+","+a1)).Match(context.Background(), "steam", "m1"); err != nil {
		t.Errorf("repeated identical asset rejected: %v", err)
	}
}

func TestTelemetryBodies(t *testing.T) {
	zipped := gz(t, telemetryBody)
	badChecksum := []byte(zipped)
	badChecksum[len(badChecksum)-8] ^= 0xff
	limited := func(opts Options, limit int) Options {
		opts.MaxBodyBytes = int64(limit)
		return opts
	}
	size := len(telemetryBody)
	for name, tt := range map[string]struct {
		opts   Options
		reason string // empty means success
	}{
		"plain":                  {ok(telemetryBody), ""},
		"gzip":                   {ok(zipped, "Content-Encoding", "gzip"), ""},
		"gzip without header":    {ok(zipped), ""},
		"plain at limit":         {limited(ok(telemetryBody), size), ""},
		"gzip at limit":          {limited(ok(zipped), size), ""},
		"plain over limit":       {limited(ok(telemetryBody), size-1), ReasonTooLarge},
		"gzip over limit":        {limited(ok(zipped), size-1), ReasonTooLarge},
		"unknown event kept":     {ok(`[{"x":1},` + telemetryBody[1:]), ""},
		"plain cut":              {ok(telemetryBody[:size-5]), ReasonInvalidJSON},
		"gzip cut in data":       {ok(zipped[:len(zipped)/2], "Content-Encoding", "gzip"), ReasonTruncated},
		"gzip cut in trailer":    {ok(zipped[:len(zipped)-1]), ReasonTruncated},
		"gzip header, no body":   {ok("", "Content-Encoding", "gzip"), ReasonTruncated},
		"gzip bad checksum":      {ok(string(badChecksum)), ReasonCorrupt},
		"gzip header, plain":     {ok(telemetryBody, "Content-Encoding", "gzip"), ReasonCorrupt},
		"gzip twice":             {ok(gz(t, zipped), "Content-Encoding", "gzip"), ReasonInvalidJSON},
		"unsupported encoding":   {ok(telemetryBody, "Content-Encoding", "br"), ReasonEncoding},
		"empty array":            {ok(`[]`), ReasonTelemetryEmpty},
		"object":                 {ok(`{}`), ReasonInvalidSchema},
		"null":                   {ok(`null`), ReasonInvalidSchema},
		"no recognisable events": {ok(`[1,{},{"_T":""},{"_t":"LogMatchEnd"}]`), ReasonNoKnownEvent},
		"short of content length": {always(func() *http.Response {
			resp := respond(http.StatusOK, telemetryBody)
			resp.ContentLength = int64(size + 1)
			return resp
		}), ReasonTruncated},
	} {
		t.Run(name, func(t *testing.T) {
			payload, err := NewClient(tt.opts).Telemetry(context.Background(), assetURL)
			if tt.reason != "" {
				wantReason(t, err, StageTelemetry, tt.reason)
				if payload.Body != nil {
					t.Error("failed fetch returned a body")
				}
				return
			}
			if err != nil || !json.Valid(payload.Body) || !strings.HasSuffix(string(payload.Body), telemetryBody[1:]) {
				t.Errorf("body %q, err %v", payload.Body, err)
			}
		})
	}
}

func TestTelemetryRedirects(t *testing.T) {
	const signed = assetURL + "?sig=SECRET"
	for name, tt := range map[string]struct {
		location, reason string
		requests         int
	}{
		"https":     {"https://other.invalid/m1", "", 2},
		"downgrade": {"http://other.invalid/m1?sig=SECRET", ReasonRedirectRefused, 1},
		"loop":      {signed, ReasonRedirectRefused, maxRedirects + 1},
	} {
		t.Run(name, func(t *testing.T) {
			requests := 0
			c := NewClient(Options{Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
				requests++
				if req.Header.Get("Authorization") != "" || req.Header.Get("Referer") != "" {
					t.Errorf("sensitive headers sent: %v", req.Header)
				}
				if req.URL.Host == "other.invalid" {
					return respond(http.StatusOK, telemetryBody), nil
				}
				return respond(http.StatusFound, "", "Location", tt.location), nil
			})})
			_, err := c.Telemetry(context.Background(), signed)
			if tt.reason == "" {
				if err != nil {
					t.Error(err)
				}
			} else {
				wantReason(t, err, StageTelemetry, tt.reason)
			}
			if err != nil && strings.Contains(err.Error(), "SECRET") {
				t.Errorf("signed URL leaked: %v", err)
			}
			if requests != tt.requests {
				t.Errorf("%d requests, want %d", requests, tt.requests)
			}
		})
	}
}

func TestTimeoutAndCancel(t *testing.T) {
	block := roundTripper(func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	_, err := NewClient(Options{Transport: block, Timeout: time.Millisecond}).Telemetry(context.Background(), assetURL)
	wantReason(t, err, StageTelemetry, ReasonTimeout)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = NewClient(Options{Transport: block}).Telemetry(ctx, assetURL)
	wantReason(t, err, StageTelemetry, ReasonCanceled)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v does not wrap context.Canceled", err)
	}
}

// upstream serves any match ID; telemetry for the IDs in broken is cut short.
func upstream(t *testing.T, requests *[]string, broken string) *Client {
	t.Helper()
	return NewClient(Options{Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
		*requests = append(*requests, req.URL.String())
		id := req.URL.Path[strings.LastIndex(req.URL.Path, "/")+1:]
		if req.URL.Host == "api.pubg.com" {
			return respond(http.StatusOK, strings.ReplaceAll(matchBody, "m1", id)), nil
		}
		body := gz(t, telemetryBody)
		if id == broken {
			body = body[:len(body)/2]
		}
		return respond(http.StatusOK, body, "Content-Encoding", "gzip"), nil
	})})
}

func record(shard, id string) discovery.Record {
	return discovery.Record{Shard: shard, MatchID: id, Source: discovery.SourceIDsFile}
}

func wantFile(t *testing.T, path, want string) {
	t.Helper()
	if got, err := os.ReadFile(path); err != nil || string(got) != want {
		t.Errorf("%s = %q (%v), want %q", path, got, err, want)
	}
}

func TestCollect(t *testing.T) {
	data := t.TempDir()
	var requests []string
	records := []discovery.Record{record("steam", "m1"), record("steam", "m1"), record("steam", "m2"), record("kakao", "m1")}
	results, err := Collect(context.Background(), upstream(t, &requests, "m2"), records, data, "demo")
	if err != nil {
		t.Fatal(err)
	}
	wantRequests := []string{
		"https://api.pubg.com/shards/steam/matches/m1", "https://example.invalid/m1",
		"https://api.pubg.com/shards/steam/matches/m2", "https://example.invalid/m2",
		"https://api.pubg.com/shards/kakao/matches/m1", "https://example.invalid/m1",
	}
	if !reflect.DeepEqual(requests, wantRequests) {
		t.Errorf("requests %v, want %v", requests, wantRequests)
	}
	var got []string
	for _, r := range results {
		got = append(got, strings.Join([]string{r.Shard, r.MatchID, r.Outcome, r.Stage, r.Reason}, " "))
	}
	want := []string{"steam m1 complete  ", "steam m2 failed telemetry body_truncated", "kakao m1 complete  "}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("results %q, want %q", got, want)
	}
	for _, shard := range []string{"steam", "kakao"} {
		wantFile(t, filepath.Join(data, "bronze", "matches", shard, "m1.json"), matchBody)
		wantFile(t, filepath.Join(data, "bronze", "telemetry", shard, "m1.json"), telemetryBody)
		for _, kind := range []string{"matches", "telemetry"} {
			if entries, err := os.ReadDir(filepath.Join(data, "bronze", kind, shard)); err != nil || len(entries) != 1 {
				t.Errorf("%s/%s holds %v (%v), want only m1.json", kind, shard, entries, err)
			}
		}
	}

	raw, err := os.ReadFile(ResultsPath(data, "demo"))
	if err != nil {
		t.Fatal(err)
	}
	var stored []Result
	for dec := json.NewDecoder(bytes.NewReader(raw)); dec.More(); {
		var r Result
		if err := dec.Decode(&r); err != nil {
			t.Fatal(err)
		}
		stored = append(stored, r)
	}
	if !reflect.DeepEqual(stored, results) {
		t.Errorf("stored %+v, returned %+v", stored, results)
	}

	requests = nil
	if _, err := Collect(context.Background(), upstream(t, &requests, ""), records, data, "demo"); !errors.Is(err, ErrResultsExist) || len(requests) != 0 {
		t.Errorf("rerun: err %v, requests %v", err, requests)
	}
	wantFile(t, ResultsPath(data, "demo"), string(raw))
}

func TestCollectRejectsUnsafeInput(t *testing.T) {
	for name, tt := range map[string]struct {
		runID string
		rec   discovery.Record
	}{
		"run ID":   {"../x", record("steam", "m1")},
		"shard":    {"demo", record("../x", "m1")},
		"match ID": {"demo", record("steam", "../x")},
	} {
		t.Run(name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "data")
			var requests []string
			if _, err := Collect(context.Background(), upstream(t, &requests, ""), []discovery.Record{tt.rec}, data, tt.runID); err == nil {
				t.Error("accepted")
			}
			if _, err := os.Stat(data); !os.IsNotExist(err) || len(requests) != 0 {
				t.Errorf("wrote files (%v) or sent %v", err, requests)
			}
		})
	}
}

func TestCollectRejectsSymlinksInsideDataRoot(t *testing.T) {
	for _, link := range []string{"bronze", "bronze/telemetry", "bronze/matches/steam", "runs", "runs/demo"} {
		t.Run(link, func(t *testing.T) {
			data, outside := t.TempDir(), t.TempDir()
			path := filepath.Join(data, filepath.FromSlash(link))
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(outside, path); err != nil {
				t.Skipf("platform limitation: cannot create symlinks here: %v", err)
			}
			var requests []string
			if _, err := Collect(context.Background(), upstream(t, &requests, ""), []discovery.Record{record("steam", "m1")}, data, "demo"); err == nil {
				t.Error("accepted")
			}
			if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 || len(requests) != 0 {
				t.Errorf("outside holds %v (%v), requests %v", entries, err, requests)
			}
		})
	}
}

func TestCollectStopsOnStorageFailure(t *testing.T) {
	data := t.TempDir()
	// A directory where the file belongs makes the final rename fail.
	if err := os.MkdirAll(filepath.Join(data, "bronze", "matches", "steam", "m1.json"), 0o755); err != nil {
		t.Fatal(err)
	}
	var requests []string
	results, err := Collect(context.Background(), upstream(t, &requests, ""), []discovery.Record{record("steam", "m1"), record("steam", "m2")}, data, "demo")
	if err == nil || len(results) != 1 || results[0].Stage != StageStorage || results[0].Reason != ReasonWriteFailed || len(requests) != 2 {
		t.Errorf("err %v, results %+v, requests %v", err, results, requests)
	}
	if entries, err := os.ReadDir(filepath.Join(data, "bronze", "matches", "steam")); err != nil || len(entries) != 1 {
		t.Errorf("temporary files left: %v (%v)", entries, err)
	}
}

// failRename makes the listed rename calls of writePair fail, counting from 1.
func failRename(t *testing.T, calls ...int) {
	t.Helper()
	count := 0
	rename = func(from, to string) error {
		count++
		for _, call := range calls {
			if count == call {
				return errors.New("synthetic rename failure")
			}
		}
		return os.Rename(from, to)
	}
	t.Cleanup(func() { rename = os.Rename })
}

// collectVersion collects steam/m1 with bodies that differ per version.
func collectVersion(data, runID, version string) (match, telemetry string, results []Result, err error) {
	match = strings.Replace(matchBody, "Example", version, 1)
	telemetry = strings.Replace(telemetryBody, `"damage":10`, `"damage":10,"v":"`+version+`"`, 1)
	client := NewClient(Options{Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == "api.pubg.com" {
			return respond(http.StatusOK, match), nil
		}
		return respond(http.StatusOK, telemetry), nil
	})})
	results, err = Collect(context.Background(), client, []discovery.Record{record("steam", "m1")}, data, runID)
	return match, telemetry, results, err
}

func wantWriteFailed(t *testing.T, results []Result, err error) {
	t.Helper()
	if err == nil || len(results) != 1 || results[0].Outcome != OutcomeFailed || results[0].Stage != StageStorage || results[0].Reason != ReasonWriteFailed {
		t.Errorf("err %v, results %+v, want one write_failed", err, results)
	}
}

func wantEntries(t *testing.T, dir string, want int) {
	t.Helper()
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != want {
		t.Errorf("%s holds %v (%v), want %d entries", dir, entries, err, want)
	}
}

func TestCollectReplacesPair(t *testing.T) {
	data := t.TempDir()
	matches, telemetries := filepath.Join(data, "bronze", "matches", "steam"), filepath.Join(data, "bronze", "telemetry", "steam")
	for _, version := range []string{"old", "new"} {
		match, telemetry, _, err := collectVersion(data, version, version)
		if err != nil {
			t.Fatal(err)
		}
		wantFile(t, filepath.Join(matches, "m1.json"), match)
		wantFile(t, filepath.Join(telemetries, "m1.json"), telemetry)
		wantEntries(t, matches, 1)
		wantEntries(t, telemetries, 1)
	}
}

// CR-002-04: whichever step fails, the old pair stays byte for byte.
func TestCollectRestoresOldPairOnFailure(t *testing.T) {
	for name, call := range map[string]int{
		"set aside match": 1, "set aside telemetry": 2, "publish match": 3, "publish telemetry": 4,
	} {
		t.Run(name, func(t *testing.T) {
			data := t.TempDir()
			match, telemetry, _, err := collectVersion(data, "first", "old")
			if err != nil {
				t.Fatal(err)
			}
			failRename(t, call)
			_, _, results, err := collectVersion(data, "second", "new")
			wantWriteFailed(t, results, err)
			for kind, want := range map[string]string{"matches": match, "telemetry": telemetry} {
				dir := filepath.Join(data, "bronze", kind, "steam")
				wantFile(t, filepath.Join(dir, "m1.json"), want)
				wantEntries(t, dir, 1)
			}
		})
	}
}

func TestCollectFirstPairFailureLeavesNothing(t *testing.T) {
	data := t.TempDir()
	failRename(t, 4) // publish telemetry
	_, _, results, err := collectVersion(data, "first", "new")
	wantWriteFailed(t, results, err)
	wantEntries(t, filepath.Join(data, "bronze", "matches", "steam"), 0)
	wantEntries(t, filepath.Join(data, "bronze", "telemetry", "steam"), 0)
}

func TestCollectKeepsOldFileWhenRestoreFails(t *testing.T) {
	data := t.TempDir()
	match, telemetry, _, err := collectVersion(data, "first", "old")
	if err != nil {
		t.Fatal(err)
	}
	failRename(t, 4, 5) // publish telemetry, then restore match
	_, _, results, err := collectVersion(data, "second", "new")
	wantWriteFailed(t, results, err)
	kept, globErr := filepath.Glob(filepath.Join(data, "bronze", "matches", "steam", ".tmp-*", "old"))
	if globErr != nil || len(kept) != 1 {
		t.Fatalf("kept %v (%v), want the old match", kept, globErr)
	}
	wantFile(t, kept[0], match)
	if err != nil && !strings.Contains(err.Error(), filepath.Dir(kept[0])) {
		t.Errorf("err %v does not say where the old match is", err)
	}
	wantFile(t, filepath.Join(data, "bronze", "telemetry", "steam", "m1.json"), telemetry)
}

func failRemove(t *testing.T) {
	t.Helper()
	remove = func(string) error { return errors.New("synthetic remove failure") }
	t.Cleanup(func() { remove = os.Remove })
}

// CR-002-04: a new match that cannot be taken back must not meet old telemetry.
func TestCollectNeverPairsNewMatchWithOldTelemetry(t *testing.T) {
	for name, hadMatch := range map[string]bool{"old pair": true, "old telemetry only": false} {
		t.Run(name, func(t *testing.T) {
			data := t.TempDir()
			match, telemetry, _, err := collectVersion(data, "first", "old")
			if err != nil {
				t.Fatal(err)
			}
			matches, telemetries := filepath.Join(data, "bronze", "matches", "steam"), filepath.Join(data, "bronze", "telemetry", "steam")
			wantKept := map[string]string{telemetries: telemetry}
			if hadMatch {
				wantKept[matches] = match
			} else if err := os.Remove(filepath.Join(matches, "m1.json")); err != nil {
				t.Fatal(err)
			}

			failRemove(t)
			failRename(t, 4, 5) // publish telemetry, then the first restore
			newMatch, _, results, err := collectVersion(data, "second", "new")
			wantWriteFailed(t, results, err)
			wantFile(t, filepath.Join(matches, "m1.json"), newMatch)
			if _, statErr := os.Lstat(filepath.Join(telemetries, "m1.json")); !os.IsNotExist(statErr) {
				t.Errorf("telemetry is next to the new match (%v)", statErr)
			}
			for dir, want := range wantKept {
				kept, globErr := filepath.Glob(filepath.Join(dir, ".tmp-*", "old"))
				if globErr != nil || len(kept) != 1 {
					t.Fatalf("%s kept %v (%v), want one old file", dir, kept, globErr)
				}
				wantFile(t, kept[0], want)
				if err != nil && !strings.Contains(err.Error(), filepath.Dir(kept[0])) {
					t.Errorf("err %v does not name %s", err, kept[0])
				}
			}
		})
	}
}

// Restoring the old match over the new one makes up for a failed removal.
func TestCollectRestoresOldPairWhenRemoveFails(t *testing.T) {
	data := t.TempDir()
	match, telemetry, _, err := collectVersion(data, "first", "old")
	if err != nil {
		t.Fatal(err)
	}
	failRemove(t)
	failRename(t, 4) // publish telemetry
	_, _, results, err := collectVersion(data, "second", "new")
	wantWriteFailed(t, results, err)
	for kind, want := range map[string]string{"matches": match, "telemetry": telemetry} {
		dir := filepath.Join(data, "bronze", kind, "steam")
		wantFile(t, filepath.Join(dir, "m1.json"), want)
		wantEntries(t, dir, 1)
	}
}

// CR-002-03: resources without an ID must not be joined with each other.
func TestCollectRejectsUnidentifiedAsset(t *testing.T) {
	for _, id := range []string{`null`, `""`, `" \t\n"`} {
		t.Run(id, func(t *testing.T) {
			data := t.TempDir()
			body := strings.ReplaceAll(matchBody, `"id":"a1"`, `"id":`+id)
			var requests []string
			client := NewClient(Options{Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
				requests = append(requests, req.URL.String())
				if req.URL.Host == "api.pubg.com" {
					return respond(http.StatusOK, body), nil
				}
				return respond(http.StatusOK, telemetryBody), nil
			})})
			results, err := Collect(context.Background(), client, []discovery.Record{record("steam", "m1")}, data, "demo")
			if err != nil || len(results) != 1 || results[0].Stage != StageMatch || results[0].Reason != ReasonInvalidSchema {
				t.Errorf("err %v, results %+v", err, results)
			}
			if !reflect.DeepEqual(requests, []string{matchURL}) {
				t.Errorf("requests %v, want only the match", requests)
			}
			wantEntries(t, filepath.Join(data, "bronze", "matches", "steam"), 0)
			wantEntries(t, filepath.Join(data, "bronze", "telemetry", "steam"), 0)
		})
	}
}

// CR-002-06 and CR-002-07: a rejected body is never published, with or without
// an old pair, and an old pair stays byte for byte.
func TestCollectRejectsInvalidContent(t *testing.T) {
	badMatch := strings.Replace(matchBody, "Example", "bad\xff", 1)
	badTelemetry := strings.Replace(telemetryBody, `"damage":10`, `"damage":10,"note":"bad`+"\xff"+`"`, 1)
	for _, body := range []string{badMatch, badTelemetry} {
		if !strings.Contains(body, "\xff") || !json.Valid([]byte(body)) {
			t.Fatalf("fixture %q must hold 0xff and pass json.Valid", body)
		}
	}
	for name, tt := range map[string]struct {
		match, telemetry, stage, reason string
	}{
		"unlisted Log event":      {matchBody, `[{"_T":"LogNotAnEvent"}]`, StageTelemetry, ReasonNoKnownEvent},
		"bare Log":                {matchBody, `[{"_T":"Log"}]`, StageTelemetry, ReasonNoKnownEvent},
		"known event, other case": {matchBody, `[{"_T":"logmatchend"}]`, StageTelemetry, ReasonNoKnownEvent},
		"match not UTF-8":         {badMatch, telemetryBody, StageMatch, ReasonInvalidJSON},
		"telemetry not UTF-8":     {matchBody, badTelemetry, StageTelemetry, ReasonInvalidJSON},
	} {
		for _, zipped := range []bool{false, true} {
			for _, hadPair := range []bool{false, true} {
				label := name + ", plain"
				if zipped {
					label = name + ", gzip"
				}
				if hadPair {
					label += ", old pair"
				}
				t.Run(label, func(t *testing.T) {
					data := t.TempDir()
					old := map[string]string{}
					if hadPair {
						match, telemetry, _, err := collectVersion(data, "first", "old")
						if err != nil {
							t.Fatal(err)
						}
						old["matches"], old["telemetry"] = match, telemetry
					}
					client := NewClient(Options{Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
						body := tt.telemetry
						if req.URL.Host == "api.pubg.com" {
							body = tt.match
						}
						if zipped {
							return respond(http.StatusOK, gz(t, body), "Content-Encoding", "gzip"), nil
						}
						return respond(http.StatusOK, body), nil
					})})
					results, err := Collect(context.Background(), client, []discovery.Record{record("steam", "m1")}, data, "second")
					if err != nil || len(results) != 1 || results[0].Outcome != OutcomeFailed || results[0].Stage != tt.stage || results[0].Reason != tt.reason {
						t.Errorf("err %v, results %+v, want %s: %s", err, results, tt.stage, tt.reason)
					}
					for _, kind := range []string{"matches", "telemetry"} {
						dir := filepath.Join(data, "bronze", kind, "steam")
						if !hadPair {
							wantEntries(t, dir, 0)
							continue
						}
						wantEntries(t, dir, 1)
						wantFile(t, filepath.Join(dir, "m1.json"), old[kind])
					}
				})
			}
		}
	}
}

func TestTelemetryAcceptsKnownEvents(t *testing.T) {
	bodies := []string{
		`[{"_T":"LogNotAnEvent"},{"_T":"LogMatchEnd"}]`,
		`[{"_T":"LogMatchEnd"},{"_T":"LogNotAnEvent"},{"_T":"Log"}]`,
		`[{"_T":"LogMatchEnd","note":"Tiếng Việt"}]`,
	}
	for _, typ := range []string{
		"LogMatchStart", "LogMatchEnd", "LogPlayerAttack", "LogPlayerTakeDamage", "LogPlayerMakeGroggy",
		"LogPlayerRevive", "LogPlayerKillV2", "LogPlayerPosition", "LogGameStatePeriodic", "LogPhaseChange",
	} {
		bodies = append(bodies, `[{"_T":"`+typ+`"}]`)
	}
	for _, body := range bodies {
		payload, err := NewClient(ok(body)).Telemetry(context.Background(), assetURL)
		if err != nil || string(payload.Body) != body {
			t.Errorf("%s: body %q, err %v", body, payload.Body, err)
		}
	}
}

func TestRepeatedContentEncodingRejected(t *testing.T) {
	_, err := NewClient(always(func() *http.Response {
		resp := respond(http.StatusOK, gz(t, telemetryBody))
		resp.Header.Add("Content-Encoding", "gzip")
		resp.Header.Add("Content-Encoding", "br")
		return resp
	})).Telemetry(context.Background(), assetURL)
	wantReason(t, err, StageTelemetry, ReasonEncoding)
}

func TestCollectCanceledLeavesNoResult(t *testing.T) {
	data := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := NewClient(Options{Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
		cancel()
		return nil, req.Context().Err()
	})})
	results, err := Collect(ctx, client, []discovery.Record{record("steam", "m1"), record("steam", "m2")}, data, "demo")
	if !errors.Is(err, context.Canceled) || len(results) != 0 {
		t.Errorf("err %v, results %+v", err, results)
	}
	wantFile(t, ResultsPath(data, "demo"), "")
}
