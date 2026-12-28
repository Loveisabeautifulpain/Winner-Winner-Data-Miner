package pubg

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

func TestLiveTransportRefuses(t *testing.T) {
	for name, tt := range map[string]struct {
		stage, method, url string
		keyed, want        bool
	}{
		"listing":                {StageTournaments, "GET", "https://api.pubg.com/tournaments", true, true},
		"listing query":          {StageTournaments, "GET", "https://api.pubg.com/tournaments?a=b", true, false},
		"listing POST":           {StageTournaments, "POST", "https://api.pubg.com/tournaments", true, false},
		"detail":                 {StageTournament, "GET", "https://api.pubg.com/tournaments/t1", true, true},
		"detail of another":      {StageTournament, "GET", "https://api.pubg.com/tournaments/t2", true, false},
		"detail elsewhere":       {StageTournament, "GET", "https://elsewhere.invalid/tournaments/t1", true, false},
		"match":                  {StageMatch, "GET", "https://api.pubg.com/shards/tournament/matches/m1", false, true},
		"match with key":         {StageMatch, "GET", "https://api.pubg.com/shards/tournament/matches/m1", true, false},
		"match of another shard": {StageMatch, "GET", "https://api.pubg.com/shards/steam/matches/m1", false, false},
		"asset":                  {StageTelemetry, "GET", "https://telemetry-cdn.pubg.com/a?sig=x", false, true},
		"asset on old host":      {StageTelemetry, "GET", "https://telemetry-cdn.playbattlegrounds.com/a", false, true},
		"asset with key":         {StageTelemetry, "GET", "https://telemetry-cdn.pubg.com/a", true, false},
		"asset with port":        {StageTelemetry, "GET", "https://telemetry-cdn.pubg.com:8443/a", false, false},
		"asset with user":        {StageTelemetry, "GET", "https://u@telemetry-cdn.pubg.com/a", false, false},
		"asset over HTTP":        {StageTelemetry, "GET", "http://telemetry-cdn.pubg.com/a", false, false},
		"asset elsewhere":        {StageTelemetry, "GET", "https://elsewhere.invalid/a", false, false},
		"samples":                {StageSamples, "GET", "https://api.pubg.com/shards/steam/samples", true, false},
		"unknown stage":          {"", "GET", "https://api.pubg.com/tournaments", true, false},
	} {
		t.Run(name, func(t *testing.T) {
			sent := 0
			transport, err := NewLiveTransport(roundTripper(func(*http.Request) (*http.Response, error) {
				sent++
				return respond(200, ""), nil
			}), "t1")
			if err != nil {
				t.Fatal(err)
			}
			req, err := http.NewRequestWithContext(context.WithValue(context.Background(), stageKey{}, tt.stage), tt.method, tt.url, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tt.keyed {
				req.Header.Set("Authorization", "Bearer "+tournamentTestKey)
			}
			_, err = transport.RoundTrip(req)
			if (err == nil) != tt.want || (sent == 1) != tt.want || err != nil && !errors.Is(err, ErrRequestRefused) {
				t.Errorf("err %v, %d sent", err, sent)
			}
		})
	}
}

func TestLiveTransportCap(t *testing.T) {
	sent := 0
	transport, err := NewLiveTransport(roundTripper(func(*http.Request) (*http.Response, error) {
		sent++
		return respond(503, ""), nil
	}), "t1")
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewLiveTournamentClient(tournamentTestKey, Options{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < MaxLiveRequests; i++ {
		_, _, err := client.List(context.Background())
		wantReason(t, err, StageTournaments, "http_503")
	}
	_, _, err = client.List(context.Background())
	wantReason(t, err, StageTournaments, ReasonRequestRefused)
	var fetchErr *Error
	if errors.As(err, &fetchErr) && fetchErr.Transient() {
		t.Error("a refused request may be retried")
	}
	if sent != MaxLiveRequests {
		t.Errorf("%d requests", sent)
	}
}

func TestLiveClientNeedsLiveTransport(t *testing.T) {
	for name, transport := range map[string]http.RoundTripper{"nil": nil, "default": http.DefaultTransport} {
		if _, err := NewLiveTournamentClient(tournamentTestKey, Options{Transport: transport}); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestStageOfRedirect(t *testing.T) {
	var stages []string
	client := NewClient(Options{Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
		stages = append(stages, StageOf(req))
		if len(stages) == 1 {
			return respond(302, "", "Location", apiBase+"steam/matches/asset1"), nil
		}
		return respond(200, `[{"_T":"LogMatchStart"}]`), nil
	})})
	if _, err := client.Telemetry(context.Background(), apiBase+"steam/matches/asset0"); err != nil {
		t.Fatal(err)
	}
	if len(stages) != 2 || stages[0] != StageTelemetry || stages[1] != StageTelemetry {
		t.Errorf("stages %v", stages)
	}
}
