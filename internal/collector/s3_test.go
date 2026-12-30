package collector

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/s3store"
)

func TestS3Pair(t *testing.T) {
	// The default test is entirely local. A disposable SeaweedFS bucket can
	// replace the stub for the same write/read/skip integration check.
	var mu sync.Mutex
	var writes []string
	objects := map[string]string{}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			t.Error("missing v4 signature")
		}
		k := r.URL.Path
		switch r.Method {
		case "HEAD":
			return
		case "GET":
			value, ok := objects[k]
			if !ok {
				w.WriteHeader(404)
				io.WriteString(w, "<Error><Code>NoSuchKey</Code></Error>")
				return
			}
			io.WriteString(w, value)
		case "PUT":
			data, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			objects[k] = string(data)
			writes = append(writes, k)
		default:
			t.Errorf("unexpected method %s", r.Method)
		}
	}))
	defer stub.Close()
	env := map[string]string{"WWDM_S3_ENDPOINT": stub.URL, "WWDM_S3_BUCKET": "wwdm-smoke", "WWDM_S3_REGION": "us-east-1", "WWDM_S3_ACCESS_KEY": "test", "WWDM_S3_SECRET_KEY": "test"}
	live := os.Getenv("WWDM_TEST_LOCAL_SEAWEED") == "1"
	if live {
		env["WWDM_S3_ENDPOINT"] = "http://127.0.0.1:18333"
		env["WWDM_S3_ACCESS_KEY"] = os.Getenv("WWDM_S3_ACCESS_KEY")
		env["WWDM_S3_SECRET_KEY"] = os.Getenv("WWDM_S3_SECRET_KEY")
	}
	store, err := s3store.New(func(k string) string { return env[k] }, 1<<20, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	u := &upstream{version: "offline"}
	opts := options(u, newClock())
	opts.Bronze = store
	root := t.TempDir()
	for i, run := range []string{"initial", "again"} {
		report, err := Run(context.Background(), ids("storage-fixture"), root, run, opts)
		if err != nil {
			t.Fatal(err)
		}
		wantCounts(t, report.Summary, 1-i, i, 0, 0)
		if u.total() != 2 {
			t.Fatal("unexpected upstream requests")
		}
	}
	if _, err := os.Stat(root + "/bronze"); !os.IsNotExist(err) {
		t.Fatal("local Bronze created")
	}
	if live {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	prefix := "/wwdm-smoke/bronze/"
	if len(writes) != 3 {
		t.Fatalf("got %d writes", len(writes))
	}
	for i, kind := range []string{"telemetry", "matches", "manifests"} {
		if writes[i] != prefix+kind+"/steam/storage-fixture.json" {
			t.Errorf("wrong write order %v", writes)
		}
	}
}

func TestS3ReadFailureStopsPool(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "HEAD" {
			http.Error(w, "PRIVATE_RESPONSE", http.StatusForbidden)
		}
	}))
	defer srv.Close()
	env := map[string]string{"WWDM_S3_ENDPOINT": srv.URL, "WWDM_S3_BUCKET": "private", "WWDM_S3_REGION": "us-east-1", "WWDM_S3_ACCESS_KEY": "test", "WWDM_S3_SECRET_KEY": "test"}
	store, err := s3store.New(func(k string) string { return env[k] }, 1024, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	u := &upstream{}
	opts := options(u, newClock())
	opts.Workers = 1
	opts.Bronze = store
	report, err := Run(context.Background(), ids("one", "two"), t.TempDir(), "fail", opts)
	if err == nil || strings.Contains(err.Error(), "PRIVATE_RESPONSE") || u.total() != 0 {
		t.Fatalf("unexpected failure handling: %v", err)
	}
	wantCounts(t, report.Summary, 0, 0, 1, 1)
}
