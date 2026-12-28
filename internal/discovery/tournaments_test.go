package discovery

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestParseTournaments(t *testing.T) {
	got, err := ParseTournaments([]byte(`{"data":[{"type":"tournament","id":"t1"},{"type":"tournament","id":"t1"},{"type":"tournament","id":"as-t2"}]}`))
	if err != nil || !reflect.DeepEqual(got, []string{"t1", "t1", "as-t2"}) {
		t.Errorf("got %q, %v", got, err)
	}
	if got, err := ParseTournaments([]byte(`{"data":[]}`)); err != nil || len(got) != 0 {
		t.Errorf("empty list: got %q, %v", got, err)
	}
	for name, raw := range map[string]string{
		"no data":     `{}`,
		"null data":   `{"data":null}`,
		"object data": `{"data":{}}`,
		"other type":  `{"data":[{"type":"SECRET","id":"t1"}]}`,
		"no id":       `{"data":[{"type":"tournament"}]}`,
		"unsafe id":   `{"data":[{"type":"tournament","id":"../SECRET"}]}`,
	} {
		if _, err := ParseTournaments([]byte(raw)); err == nil || strings.Contains(err.Error(), "SECRET") {
			t.Errorf("%s: error %v", name, err)
		}
	}
}

func TestParseTournament(t *testing.T) {
	for name, tt := range map[string]struct {
		rest string
		ids  []string
		has  bool
	}{
		"duplicates kept":  {`,"relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","id":"m1"}]}}`, []string{"m1", "m1"}, true},
		"empty":            {`,"relationships":{"matches":{"data":[]}}`, nil, true},
		"null":             {`,"relationships":{"matches":{"data":null}}`, nil, false},
		"no matches":       {`,"relationships":{}`, nil, false},
		"no relationships": {``, nil, false},
	} {
		ids, has, err := ParseTournament([]byte(`{"data":{"type":"tournament","id":"t1"`+tt.rest+`}}`), "t1")
		if err != nil || has != tt.has || !reflect.DeepEqual(ids, tt.ids) {
			t.Errorf("%s: got %q, %v, %v", name, ids, has, err)
		}
	}
	if _, _, err := ParseTournament([]byte(`{"data":{"type":"tournament","id":"t2"}}`), "t1"); !errors.Is(err, ErrTournamentMismatch) {
		t.Errorf("mismatch: %v", err)
	}
	for name, matches := range map[string]string{
		"not an array": `{}`,
		"other type":   `[{"type":"SECRET","id":"m1"}]`,
		"unsafe id":    `[{"type":"match","id":"../SECRET"}]`,
	} {
		_, _, err := ParseTournament([]byte(`{"data":{"type":"tournament","id":"t1","relationships":{"matches":{"data":`+matches+`}}}}`), "t1")
		if err == nil || strings.Contains(err.Error(), "SECRET") {
			t.Errorf("%s: error %v", name, err)
		}
	}
}
