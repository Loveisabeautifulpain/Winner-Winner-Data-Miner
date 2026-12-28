package pubg

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

const tournamentTestKey = "synthetic-tournament-key"

var tournamentTestRoutes = TournamentRoutes{
	Listing: "https://mock.invalid/listing",
	Detail:  func(id string) string { return "https://mock.invalid/detail/" + id },
}

func TestTournamentLiveDisabled(t *testing.T) {
	for name, transport := range map[string]http.RoundTripper{
		"nil": nil, "default": http.DefaultTransport, "custom": &http.Transport{},
	} {
		if _, err := NewTournamentClient(tournamentTestKey, tournamentTestRoutes, Options{Transport: transport}); !errors.Is(err, ErrTournamentLiveDisabled) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestTournamentFailures(t *testing.T) {
	list := func(c *TournamentClient) error { _, _, err := c.List(context.Background()); return err }
	detail := func(c *TournamentClient) error {
		_, _, _, err := c.Detail(context.Background(), "t1")
		return err
	}
	for name, tt := range map[string]struct {
		status int
		body   string
		call   func(*TournamentClient) error
		stage  string
		reason string
	}{
		"listing 401":      {401, tournamentTestKey, list, StageTournaments, ReasonUnauthorized},
		"listing 404":      {404, "", list, StageTournaments, "http_404"},
		"listing redirect": {302, "", list, StageTournaments, ReasonRedirectRefused},
		"listing not JSON": {200, "{", list, StageTournaments, ReasonInvalidJSON},
		"listing schema":   {200, `{}`, list, StageTournaments, ReasonInvalidSchema},
		"key echoed":       {200, `{"data":[],"note":"` + tournamentTestKey + `"}`, list, StageTournaments, ReasonInvalidSchema},
		"key escaped":      {200, `{"data":[{"type":"tournament","id":"\u0073` + tournamentTestKey[1:] + `"}]}`, list, StageTournaments, ReasonInvalidSchema},
		"detail 403":       {403, "", detail, StageTournament, ReasonUnauthorized},
		"detail 429":       {429, "", detail, StageTournament, ReasonRateLimited},
		"detail redirect":  {307, "", detail, StageTournament, ReasonRedirectRefused},
		"detail other ID":  {200, `{"data":{"type":"tournament","id":"t2"}}`, detail, StageTournament, ReasonTournamentMismatch},
	} {
		t.Run(name, func(t *testing.T) {
			requests := 0
			client, err := NewTournamentClient(tournamentTestKey, tournamentTestRoutes, Options{
				Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
					requests++
					if req.Header.Get("Authorization") != "Bearer "+tournamentTestKey {
						t.Error("request without the key")
					}
					return respond(tt.status, tt.body, "Location", "https://elsewhere.invalid/"), nil
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			err = tt.call(client)
			wantReason(t, err, tt.stage, tt.reason)
			if err != nil && strings.Contains(err.Error(), tournamentTestKey) {
				t.Error("key leaked")
			}
			if requests != 1 {
				t.Errorf("%d requests, want 1", requests)
			}
		})
	}
}

func TestContainsKey(t *testing.T) {
	const key = tournamentTestKey
	escaped := `\u0073` + key[1:]
	var all strings.Builder
	for _, r := range key {
		fmt.Fprintf(&all, `\u%04X`, r)
	}
	for name, tt := range map[string]struct {
		body string
		want bool
	}{
		"clean":               {`{"data":[],"note":"synthetic \u0073","n":[1e999,null,true]}`, false},
		"plain":               {`{"note":"` + key + `"}`, true},
		"escaped value":       {`{"note":"a ` + escaped + ` b"}`, true},
		"every character":     {`{"note":"` + all.String() + `"}`, true},
		"escaped member name": {`{"` + escaped + `":1}`, true},
		"nested":              {`{"a":[{"b":[0,"` + escaped + `"]}]}`, true},
		"repeated member":     {`{"note":"` + escaped + `","note":"x"}`, true},
		"after a big number":  {`[1e999,"` + escaped + `"]`, true},
	} {
		if got := containsKey([]byte(tt.body), key); got != tt.want {
			t.Errorf("%s: got %v", name, got)
		}
	}
}

func TestTournamentKeyStaysOnListingHost(t *testing.T) {
	for name, target := range map[string]string{
		"other host": "https://elsewhere.invalid/t1", "plain HTTP": "http://mock.invalid/t1", "empty": "",
	} {
		client, err := NewTournamentClient(tournamentTestKey, TournamentRoutes{
			Listing: tournamentTestRoutes.Listing,
			Detail:  func(string) string { return target },
		}, Options{Transport: roundTripper(func(*http.Request) (*http.Response, error) {
			t.Errorf("%s: sent a request", name)
			return nil, errors.New("unexpected")
		})})
		if err != nil {
			t.Fatal(err)
		}
		_, _, _, err = client.Detail(context.Background(), "t1")
		wantReason(t, err, StageTournament, ReasonRouteInvalid)
	}
}
