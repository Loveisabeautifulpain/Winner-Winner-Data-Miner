// Package pubg reads matches from the PUBG API and stores them as Bronze files.
//
// The API key lives only in SamplesClient and TournamentClient. Client, which
// fetches matches and telemetry, never sees it. Every request is made once: retries, rate limiting
// and concurrency belong to internal/collector.
package pubg

import (
	"bufio"
	"compress/flate"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/limiter"
)

const (
	apiBase      = "https://api.pubg.com/shards/"
	acceptHeader = "application/vnd.api+json"
	maxRedirects = 5

	// DefaultMaxBodyBytes limits a response body after decompression.
	DefaultMaxBodyBytes int64 = 256 << 20
	// DefaultTimeout covers one request including reading its body.
	DefaultTimeout = 60 * time.Second
)

// Stages at which a match can fail.
const (
	StageSamples   = "samples"
	StageMatch     = "match"
	StageTelemetry = "telemetry"
	StageStorage   = "storage"
)

// Failure reasons. Other unexpected statuses are reported as "http_<code>".
const (
	ReasonUnauthorized    = "unauthorized"     // 401 or 403 on Samples
	ReasonUnavailable     = "unavailable"      // 404 on a match
	ReasonRateLimited     = "rate_limited"     // 429
	ReasonRedirectRefused = "redirect_refused" // Samples redirect, non-HTTPS target or too many hops
	ReasonRequestRefused  = "request_refused"  // not sent, see ErrRequestRefused
	ReasonNetwork         = "network_error"
	ReasonTimeout         = "timeout"
	ReasonCanceled        = "canceled"
	ReasonTruncated       = "body_truncated"
	ReasonCorrupt         = "body_corrupt" // bad gzip data or checksum
	ReasonTooLarge        = "body_too_large"
	ReasonEncoding        = "unsupported_encoding"
	ReasonInvalidJSON     = "invalid_json"
	ReasonInvalidSchema   = "invalid_schema"
	ReasonIDMismatch      = "match_id_mismatch"
	ReasonShardMismatch   = "shard_mismatch"
	ReasonAssetMissing    = "asset_missing"
	ReasonAssetAmbiguous  = "asset_ambiguous"
	ReasonAssetURLInvalid = "asset_url_invalid"
	ReasonTelemetryEmpty  = "telemetry_empty"
	ReasonNoKnownEvent    = "telemetry_no_known_event"
	ReasonWriteFailed     = "write_failed"
)

// Error describes a failed fetch. It never carries a URL, a header or the text
// of a transport error, because those can hold tokens or signed query strings.
type Error struct {
	Stage  string
	Reason string
	Detail string // optional, safe to print
	// RetryAt is when a 429 response allows the next attempt, zero if unknown.
	RetryAt time.Time
	status  int   // HTTP status other than 200, or 0
	cause   error // context.Canceled, context.DeadlineExceeded or nil
}

// Transient reports whether the same request may succeed later: 429, 5xx, a
// timeout or a broken connection.
func (e *Error) Transient() bool {
	switch e.Reason {
	case ReasonRateLimited, ReasonNetwork, ReasonTimeout, ReasonTruncated:
		return true
	}
	return e.status >= 500
}

func (e *Error) Error() string {
	msg := e.Stage + ": " + e.Reason
	if e.Detail != "" {
		msg += ": " + e.Detail
	}
	return msg
}

// Unwrap exposes only context errors.
func (e *Error) Unwrap() error { return e.cause }

// Options configures a client. The zero value is ready for live use.
type Options struct {
	Transport    http.RoundTripper // nil means http.DefaultTransport; tests inject a mock
	MaxBodyBytes int64             // limit after decompression; <= 0 means DefaultMaxBodyBytes
	Timeout      time.Duration     // per request; <= 0 means DefaultTimeout
	Now          func() time.Time  // for Error.RetryAt; nil means time.Now
	// OnResponse, if set, is called once for every request sent, with the
	// response headers, or with nil if there was no response.
	OnResponse func(http.Header)
	// OnRateLimited, if set, is called for every 429, before OnResponse, with
	// the same time as Error.RetryAt.
	OnRateLimited func(retryAt time.Time)
}

// Payload is a validated response body after decompression. DownloadedBytes
// counts bytes read from the wire and is set even when the fetch failed.
type Payload struct {
	Body            []byte
	DownloadedBytes int64
}

// SamplesClient lists sample matches. It holds the API key and refuses every
// redirect, so the key cannot leave the API host.
type SamplesClient struct {
	key   string
	fetch fetcher
}

// NewSamplesClient rejects a key that is empty or not a plain token.
func NewSamplesClient(apiKey string, opts Options) (*SamplesClient, error) {
	if err := checkKey(apiKey); err != nil {
		return nil, err
	}
	return &SamplesClient{key: apiKey, fetch: newFetcher(opts, noRedirect)}, nil
}

func checkKey(apiKey string) error {
	if apiKey == "" {
		return errors.New("API key is not set")
	}
	for _, r := range apiKey {
		if r <= ' ' || r > '~' || r == '"' || r == '\\' {
			return errors.New("API key contains whitespace, quotes or other invalid characters")
		}
	}
	return nil
}

func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// MatchIDs returns sample match IDs in order and with duplicates. A zero
// createdAtStart omits the filter and asks for the latest sample.
func (c *SamplesClient) MatchIDs(ctx context.Context, shard string, createdAtStart time.Time) ([]string, error) {
	if err := discovery.ValidateComponent("shard", shard); err != nil {
		return nil, err
	}
	target := apiBase + shard + "/samples"
	if !createdAtStart.IsZero() {
		query := url.Values{"filter[createdAt-start]": {createdAtStart.UTC().Format(time.RFC3339)}}
		target += "?" + query.Encode()
	}
	payload, err := c.fetch.get(ctx, StageSamples, target, c.key)
	if err != nil {
		return nil, err
	}
	if !json.Valid(payload.Body) {
		return nil, &Error{Stage: StageSamples, Reason: ReasonInvalidJSON}
	}
	ids, err := discovery.ParseSamples(payload.Body)
	if err != nil {
		// The body is valid JSON, so this names a field and never its value.
		return nil, &Error{Stage: StageSamples, Reason: ReasonInvalidSchema, Detail: err.Error()}
	}
	// A key can look like a valid ID. Returned IDs reach files, URLs and logs.
	for i, id := range ids {
		if strings.Contains(id, c.key) {
			return nil, &Error{Stage: StageSamples, Reason: ReasonInvalidSchema, Detail: fmt.Sprintf("matches.data[%d]: id contains the API key", i)}
		}
	}
	if data, err := discovery.Field(payload.Body, "data"); err != nil || !shardMatches(data, shard) {
		return nil, &Error{Stage: StageSamples, Reason: ReasonShardMismatch}
	}
	return ids, nil
}

// Client fetches matches and telemetry, which need no API key.
type Client struct {
	fetch fetcher
}

// NewClient returns a client that follows HTTPS redirects only.
func NewClient(opts Options) *Client {
	return &Client{fetch: newFetcher(opts, followHTTPS)}
}

// Match fetches one match document and resolves its telemetry URL. The URL may
// be signed: do not log it.
func (c *Client) Match(ctx context.Context, shard, matchID string) (payload Payload, telemetryURL string, err error) {
	if err := discovery.ValidateComponent("shard", shard); err != nil {
		return Payload{}, "", err
	}
	if err := discovery.ValidateComponent("match ID", matchID); err != nil {
		return Payload{}, "", err
	}
	payload, err = c.fetch.get(ctx, StageMatch, apiBase+shard+"/matches/"+matchID, "")
	if err != nil {
		return payload, "", err
	}
	telemetryURL, err = CheckMatch(payload.Body, shard, matchID)
	if err != nil {
		payload.Body = nil
		return payload, "", err
	}
	return payload, telemetryURL, nil
}

// CheckMatch validates a match document as Match does and returns its telemetry
// URL. The URL may be signed: do not log it.
func CheckMatch(raw []byte, shard, matchID string) (telemetryURL string, err error) {
	telemetryURL, reason := resolveTelemetryURL(raw, shard, matchID)
	if reason != "" {
		return "", &Error{Stage: StageMatch, Reason: reason}
	}
	return telemetryURL, nil
}

// Telemetry fetches the event array at a URL returned by Match.
func (c *Client) Telemetry(ctx context.Context, telemetryURL string) (Payload, error) {
	if u, err := url.Parse(telemetryURL); err != nil || !isPlainHTTPS(u) {
		return Payload{}, &Error{Stage: StageTelemetry, Reason: ReasonAssetURLInvalid}
	}
	payload, err := c.fetch.get(ctx, StageTelemetry, telemetryURL, "")
	if err != nil {
		return payload, err
	}
	if err := CheckTelemetry(payload.Body); err != nil {
		payload.Body = nil
		return payload, err
	}
	return payload, nil
}

// CheckTelemetry validates an event array as Telemetry does.
func CheckTelemetry(raw []byte) error {
	if reason := checkTelemetry(raw); reason != "" {
		return &Error{Stage: StageTelemetry, Reason: reason}
	}
	return nil
}

var errRedirect = errors.New("redirect refused")

func followHTTPS(req *http.Request, via []*http.Request) error {
	if len(via) > maxRedirects || !isPlainHTTPS(req.URL) {
		return errRedirect
	}
	// net/http puts the previous URL, with any signed query, in Referer.
	req.Header.Del("Referer")
	return nil
}

func isPlainHTTPS(u *url.URL) bool {
	return u.Scheme == "https" && u.Hostname() != "" && u.User == nil
}

type fetcher struct {
	http          *http.Client
	maxBody       int64
	now           func() time.Time
	onResponse    func(http.Header)
	onRateLimited func(time.Time)
}

func newFetcher(opts Options, redirect func(*http.Request, []*http.Request) error) fetcher {
	if opts.MaxBodyBytes <= 0 {
		opts.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if opts.Timeout <= 0 {
		opts.Timeout = DefaultTimeout
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.OnResponse == nil {
		opts.OnResponse = func(http.Header) {}
	}
	if opts.OnRateLimited == nil {
		opts.OnRateLimited = func(time.Time) {}
	}
	return fetcher{
		http:          &http.Client{Transport: opts.Transport, Timeout: opts.Timeout, CheckRedirect: redirect},
		maxBody:       opts.MaxBodyBytes,
		now:           opts.Now,
		onResponse:    opts.OnResponse,
		onRateLimited: opts.OnRateLimited,
	}
}

type stageKey struct{}

// StageOf returns the stage a request of this package belongs to, for use in a
// transport. A redirected request has the stage of the one it started from. The
// URL proves nothing: an asset may be anywhere, also under the match route.
func StageOf(req *http.Request) string {
	stage, _ := req.Context().Value(stageKey{}).(string)
	return stage
}

// get makes one GET. The Authorization header is set only if key is not empty.
func (f fetcher) get(ctx context.Context, stage, target, key string) (Payload, error) {
	ctx = context.WithValue(ctx, stageKey{}, stage)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return Payload{}, &Error{Stage: stage, Reason: ReasonNetwork, Detail: "cannot build request"}
	}
	req.Header.Set("Accept", acceptHeader)
	// Asking explicitly turns off net/http's own decompression, so the body is
	// decompressed exactly once, in readBody, and wire bytes can be counted.
	req.Header.Set("Accept-Encoding", "gzip")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := f.http.Do(req)
	if err != nil {
		f.onResponse(nil)
		return Payload{}, transportError(stage, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		e := statusError(stage, resp.StatusCode)
		if e.Reason == ReasonRateLimited {
			e.RetryAt = limiter.RetryAt(resp.Header, f.now())
			f.onRateLimited(e.RetryAt)
		}
		f.onResponse(resp.Header)
		return Payload{}, e
	}
	f.onResponse(resp.Header)
	return f.readBody(stage, resp)
}

func statusError(stage string, status int) *Error {
	e := &Error{Stage: stage, Reason: fmt.Sprintf("http_%d", status), status: status}
	// Requests at these stages carry the API key.
	keyed := stage == StageSamples || stage == StageTournaments || stage == StageTournament
	switch {
	case status == http.StatusTooManyRequests:
		e.Reason = ReasonRateLimited
	case stage == StageMatch && status == http.StatusNotFound:
		e.Reason = ReasonUnavailable
	case keyed && (status == http.StatusUnauthorized || status == http.StatusForbidden):
		e.Reason = ReasonUnauthorized
		e.Detail = fmt.Sprintf("HTTP %d, check the API key", status)
	case keyed && status >= 300 && status < 400:
		e.Reason = ReasonRedirectRefused
	}
	return e
}

func transportError(stage string, err error) error {
	var netErr net.Error
	switch {
	case errors.Is(err, errRedirect):
		return &Error{Stage: stage, Reason: ReasonRedirectRefused}
	case errors.Is(err, ErrRequestRefused):
		return &Error{Stage: stage, Reason: ReasonRequestRefused}
	case errors.Is(err, context.Canceled):
		return &Error{Stage: stage, Reason: ReasonCanceled, cause: context.Canceled}
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return &Error{Stage: stage, Reason: ReasonTimeout, cause: context.DeadlineExceeded}
	}
	return &Error{Stage: stage, Reason: ReasonNetwork}
}

// readBody decompresses gzip once, whether it was declared in the header or is
// only recognisable by its magic bytes, which can never start a JSON document.
func (f fetcher) readBody(stage string, resp *http.Response) (Payload, error) {
	wire := &countingReader{r: resp.Body}
	buffered := bufio.NewReader(wire)
	fail := func(err error) (Payload, error) {
		return Payload{DownloadedBytes: wire.n}, bodyError(stage, err)
	}

	magic, _ := buffered.Peek(2) // a read error comes back on the next read
	isGzip := string(magic) == "\x1f\x8b"
	// Repeated header lines mean stacked encodings, which are not supported.
	encoding := strings.Join(resp.Header.Values("Content-Encoding"), ",")
	switch strings.ToLower(strings.TrimSpace(encoding)) {
	case "", "identity":
	case "gzip", "x-gzip":
		isGzip = true
	default:
		return Payload{DownloadedBytes: wire.n}, &Error{Stage: stage, Reason: ReasonEncoding}
	}
	var body io.Reader = buffered
	if isGzip {
		unzipped, err := gzip.NewReader(buffered)
		if err != nil {
			return fail(err)
		}
		body = unzipped
	}

	// One byte past the limit tells "exactly at the limit" from "over it".
	limit := f.maxBody
	if limit < math.MaxInt64 {
		limit++
	}
	data, err := io.ReadAll(io.LimitReader(body, limit))
	if err != nil {
		return fail(err)
	}
	if int64(len(data)) > f.maxBody {
		return Payload{DownloadedBytes: wire.n}, &Error{Stage: stage, Reason: ReasonTooLarge, Detail: fmt.Sprintf("limit is %d bytes", f.maxBody)}
	}
	// net/http checks this itself; a custom RoundTripper may not.
	if wire.n < resp.ContentLength {
		return fail(io.ErrUnexpectedEOF)
	}
	return Payload{Body: data, DownloadedBytes: wire.n}, nil
}

func bodyError(stage string, err error) error {
	var corrupt flate.CorruptInputError
	switch {
	case errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, io.EOF):
		return &Error{Stage: stage, Reason: ReasonTruncated}
	case errors.Is(err, gzip.ErrHeader), errors.Is(err, gzip.ErrChecksum), errors.As(err, &corrupt):
		return &Error{Stage: stage, Reason: ReasonCorrupt}
	}
	return transportError(stage, err)
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}
