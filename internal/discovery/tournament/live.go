package tournament

import (
	"context"
	"errors"
	"net/http"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/collector"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
)

// Row scopes of a sampled run, so that no row reads as coverage of what was not
// requested.
const (
	scopeSelected   = "the selected tournament only"
	scopeFirstMatch = "the first match of the selected tournament only"
)

// LiveOptions configures RunLive.
type LiveOptions struct {
	DataDir      string
	RunID        string // must be new
	TournamentID string // the only tournament whose detail is requested
	APIKey       string // sent to the listing and that detail only
	// Collector.Transport nil means the real network, the only source of live
	// evidence. An injected transport is a mock: the bounds are the same, but
	// everything is recorded as mock evidence. An *http.Transport is refused,
	// because its answers could be either.
	Collector collector.Options
}

// RunLive lists all tournaments, reads the selected one and collects its first
// distinct match, with at most pubg.MaxLiveRequests GETs over pubg.LiveRoutes.
// As with Run, missing data is not an error: check Report.Complete. A good pair
// already in DataDir is kept and not downloaded again. It makes the data
// complete, but is no live evidence, so Matrix.LiveVerification is then
// LiveSampleIncomplete.
func RunLive(ctx context.Context, live LiveOptions) (Report, error) {
	if live.Collector.Transport == nil {
		live.Collector.Transport = pubg.DirectTransport()
		return runSample(ctx, live, EvidenceLive)
	}
	if pubg.IsRealNetwork(live.Collector.Transport) {
		return Report{}, errors.New("live tournament access uses its own network transport; inject only a mock")
	}
	return runSample(ctx, live, EvidenceMock)
}

// runSample is RunLive with a transport whose kind of evidence is known.
func runSample(ctx context.Context, live LiveOptions, evidence string) (Report, error) {
	opts := Options{
		DataDir: live.DataDir, RunID: live.RunID, Shard: pubg.LiveShard,
		APIKey: live.APIKey, Routes: pubg.LiveRoutes(), Collector: live.Collector,
	}
	r, err := newRunner(opts)
	if err != nil {
		return Report{}, err
	}
	r.setSample(evidence)
	r.selected = live.TournamentID
	// The guard is outside the recorder, which so counts only what was sent.
	if r.transport, err = pubg.NewLiveTransport(r.net, live.TournamentID); err != nil {
		return Report{}, err
	}
	if r.client, err = pubg.NewLiveTournamentClient(live.APIKey, r.clientOptions()); err != nil {
		return Report{}, err
	}
	return r.run(ctx)
}

// setSample limits the scope to one match of one tournament. The scope is
// stored in the matrix, apart from the evidence.
func (r *runner) setSample(evidence string) {
	r.sampled, r.evidence = true, evidence
	if evidence == EvidenceLive {
		r.snapshotSource = discovery.SourceTournamentLive
	}
	r.report.Matrix = newMatrix(r.opts.RunID, evidence)
	r.report.Matrix.Scope = ScopeOneMatch
}

// offline refuses every request.
type offline struct{}

func (offline) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, pubg.ErrRequestRefused
}
