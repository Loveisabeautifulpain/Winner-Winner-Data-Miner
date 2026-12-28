package pubg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
)

// Stages of tournament discovery.
const (
	StageTournaments = "tournament_listing"
	StageTournament  = "tournament_detail"
)

// Failure reasons used only by TournamentClient.
const (
	ReasonTournamentMismatch = "tournament_id_mismatch"
	ReasonRouteInvalid       = "route_invalid" // not HTTPS, or not on the host of the listing
)

// ErrTournamentLiveDisabled is returned instead of using the real network with
// routes of the caller, which are not verified.
var ErrTournamentLiveDisabled = errors.New("tournament routes are not verified; live access is disabled")

// IsRealNetwork reports whether an Options.Transport is the standard network
// transport rather than an injected mock. It cannot see through a wrapper.
func IsRealNetwork(transport http.RoundTripper) bool {
	if transport == nil {
		return true
	}
	_, ok := transport.(*http.Transport)
	return ok
}

// TournamentRoutes are supplied by the caller for a mock. LiveRoutes are the
// only ones used on the real network.
type TournamentRoutes struct {
	Listing string                 // full HTTPS URL
	Detail  func(id string) string // full HTTPS URL on the same host; nil if unknown
}

// TournamentClient lists tournaments and reads their details. Like
// SamplesClient it sends the API key and refuses every redirect.
type TournamentClient struct {
	key    string
	routes TournamentRoutes
	host   string
	fetch  fetcher
}

// NewTournamentClient needs an injected transport and otherwise fails with
// ErrTournamentLiveDisabled.
func NewTournamentClient(apiKey string, routes TournamentRoutes, opts Options) (*TournamentClient, error) {
	if IsRealNetwork(opts.Transport) {
		return nil, ErrTournamentLiveDisabled
	}
	return newTournamentClient(apiKey, routes, opts)
}

func newTournamentClient(apiKey string, routes TournamentRoutes, opts Options) (*TournamentClient, error) {
	if err := checkKey(apiKey); err != nil {
		return nil, err
	}
	listing, err := url.Parse(routes.Listing)
	if err != nil || !isPlainHTTPS(listing) {
		return nil, errors.New("tournament listing route is not an HTTPS URL")
	}
	return &TournamentClient{key: apiKey, routes: routes, host: listing.Host, fetch: newFetcher(opts, noRedirect)}, nil
}

// List returns the listing and its tournament IDs in order, with duplicates.
func (c *TournamentClient) List(ctx context.Context) (Payload, []string, error) {
	payload, err := c.get(ctx, StageTournaments, c.routes.Listing)
	if err != nil {
		return payload, nil, err
	}
	ids, err := discovery.ParseTournaments(payload.Body)
	if err != nil {
		return Payload{DownloadedBytes: payload.DownloadedBytes}, nil, &Error{Stage: StageTournaments, Reason: ReasonInvalidSchema, Detail: err.Error()}
	}
	return payload, ids, nil
}

// Detail returns one detail document and its match IDs in order, with
// duplicates. hasMatches is as in discovery.ParseTournament.
func (c *TournamentClient) Detail(ctx context.Context, id string) (payload Payload, matchIDs []string, hasMatches bool, err error) {
	if err := discovery.ValidateComponent("tournament ID", id); err != nil {
		return Payload{}, nil, false, err
	}
	var target string
	if c.routes.Detail != nil {
		target = c.routes.Detail(id)
	}
	if u, err := url.Parse(target); err != nil || !isPlainHTTPS(u) || u.Host != c.host {
		return Payload{}, nil, false, &Error{Stage: StageTournament, Reason: ReasonRouteInvalid}
	}
	payload, err = c.get(ctx, StageTournament, target)
	if err != nil {
		return payload, nil, false, err
	}
	matchIDs, hasMatches, err = discovery.ParseTournament(payload.Body, id)
	if err != nil {
		reason := ReasonInvalidSchema
		if errors.Is(err, discovery.ErrTournamentMismatch) {
			reason = ReasonTournamentMismatch
		}
		return Payload{DownloadedBytes: payload.DownloadedBytes}, nil, false, &Error{Stage: StageTournament, Reason: reason, Detail: err.Error()}
	}
	return payload, matchIDs, hasMatches, nil
}

func (c *TournamentClient) get(ctx context.Context, stage, target string) (Payload, error) {
	payload, err := c.fetch.get(ctx, stage, target, c.key)
	if err != nil {
		return payload, err
	}
	failed := Payload{DownloadedBytes: payload.DownloadedBytes}
	if !validJSON(payload.Body) {
		return failed, &Error{Stage: stage, Reason: ReasonInvalidJSON}
	}
	// The body is stored as it is, so an echoed key must stop here.
	if containsKey(payload.Body, c.key) {
		return failed, &Error{Stage: stage, Reason: ReasonInvalidSchema, Detail: "response contains the API key"}
	}
	return payload, nil
}

// containsKey looks for key in the source of a valid JSON document and in each
// of its decoded strings, member names included, where it may have been escaped.
// If decoding fails all the same, the document counts as containing it.
func containsKey(raw []byte, key string) bool {
	if bytes.Contains(raw, []byte(key)) {
		return true
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // a number out of range is not an error here
	for {
		token, err := dec.Token()
		if err != nil {
			return !errors.Is(err, io.EOF)
		}
		if s, ok := token.(string); ok && strings.Contains(s, key) {
			return true
		}
	}
}
