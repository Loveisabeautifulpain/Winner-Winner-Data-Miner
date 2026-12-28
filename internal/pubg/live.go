package pubg

import (
	"crypto/tls"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
)

const (
	// LiveShard is the only shard whose match route is verified for tournaments.
	LiveShard = "tournament"
	// MaxLiveRequests is how many GETs one LiveTransport sends, retries included:
	// listing, detail, match and telemetry.
	MaxLiveRequests = 4

	liveListing = "https://api.pubg.com/tournaments"
)

// liveTelemetryHosts are the only hosts a live telemetry asset may be on.
var liveTelemetryHosts = map[string]bool{
	"telemetry-cdn.pubg.com":              true,
	"telemetry-cdn.playbattlegrounds.com": true,
}

// ErrRequestRefused is returned by a transport that does not send a request
// because it is out of bounds. It becomes ReasonRequestRefused, never a retry.
var ErrRequestRefused = errors.New("request refused")

// LiveRoutes returns the verified tournament routes. They are not configurable.
func LiveRoutes() TournamentRoutes {
	return TournamentRoutes{Listing: liveListing, Detail: func(id string) string { return liveListing + "/" + id }}
}

// LiveTransport lets through only the GETs that collect one match of one
// tournament, at most MaxLiveRequests of them, and no redirect. The key can go
// to the listing and to the detail of that tournament only.
type LiveTransport struct {
	next         http.RoundTripper
	tournamentID string

	mu   sync.Mutex
	sent int
}

// NewLiveTransport wraps next, which must not be nil.
func NewLiveTransport(next http.RoundTripper, tournamentID string) (*LiveTransport, error) {
	if err := discovery.ValidateComponent("tournament ID", tournamentID); err != nil {
		return nil, err
	}
	return &LiveTransport{next: next, tournamentID: tournamentID}, nil
}

// RoundTrip fails with ErrRequestRefused for a request that is not sent.
func (l *LiveTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !l.allowed(req) || !l.take() {
		return nil, ErrRequestRefused
	}
	resp, err := l.next.RoundTrip(req)
	if err == nil && resp != nil && resp.StatusCode >= 300 && resp.StatusCode < 400 {
		if resp.Body != nil {
			resp.Body.Close()
		}
		return nil, errRedirect
	}
	return resp, err
}

func (l *LiveTransport) allowed(req *http.Request) bool {
	if req.Method != http.MethodGet {
		return false
	}
	target, keyed := req.URL.String(), req.Header.Get("Authorization") != ""
	switch StageOf(req) {
	case StageTournaments:
		return keyed && target == liveListing
	case StageTournament:
		return keyed && target == liveListing+"/"+l.tournamentID
	case StageMatch:
		id, ok := strings.CutPrefix(target, apiBase+LiveShard+"/matches/")
		return !keyed && ok && discovery.ValidateComponent("match ID", id) == nil
	case StageTelemetry:
		return !keyed && isPlainHTTPS(req.URL) && liveTelemetryHosts[req.URL.Host]
	}
	return false
}

func (l *LiveTransport) take() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.sent == MaxLiveRequests {
		return false
	}
	l.sent++
	return true
}

// NewLiveTournamentClient reads the fixed LiveRoutes. opts.Transport must be a
// LiveTransport, which may wrap a mock.
func NewLiveTournamentClient(apiKey string, opts Options) (*TournamentClient, error) {
	if _, ok := opts.Transport.(*LiveTransport); !ok {
		return nil, errors.New("live tournament access needs a LiveTransport")
	}
	return newTournamentClient(apiKey, LiveRoutes(), opts)
}

// DirectTransport is the real network with exactly one GET per RoundTrip.
// http.DefaultTransport may resend a GET on its own after a reused connection
// or an HTTP/2 stream breaks, which MaxLiveRequests would not see.
func DirectTransport() http.RoundTripper {
	return &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DisableKeepAlives:   true,
		TLSHandshakeTimeout: 10 * time.Second,
		// Not nil, which turns HTTP/2 off.
		TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{},
	}
}
