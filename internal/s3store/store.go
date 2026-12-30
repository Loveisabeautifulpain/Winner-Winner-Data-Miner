// Package s3store stores collector Bronze in a private S3-compatible bucket.
// One collector owns a prefix. The manifest is always the last write of a pair.
package s3store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/logging"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

type Store struct {
	client  *s3.Client
	bucket  string
	limit   int64
	timeout time.Duration
}

func New(env func(string) string, limit int64, timeout time.Duration) (*Store, error) {
	endpoint, region, bucket := env("WWDM_S3_ENDPOINT"), env("WWDM_S3_REGION"), env("WWDM_S3_BUCKET")
	key, secret := env("WWDM_S3_ACCESS_KEY"), env("WWDM_S3_SECRET_KEY")
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") ||
		(u.Scheme != "https" && u.Scheme != "http") || (strings.HasSuffix(strings.ToLower(u.Hostname()), ".backblazeb2.com") && u.Scheme != "https") {
		return nil, errors.New("invalid WWDM_S3_ENDPOINT (B2 requires HTTPS)")
	}
	if region == "" || bucket == "" || strings.ContainsAny(bucket, "/\\ ") || key == "" || secret == "" {
		return nil, errors.New("set WWDM_S3_REGION, WWDM_S3_BUCKET, WWDM_S3_ACCESS_KEY and WWDM_S3_SECRET_KEY")
	}
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint), Region: region, UsePathStyle: true,
		Credentials:      credentials.NewStaticCredentialsProvider(key, secret, ""),
		RetryMaxAttempts: 3, Logger: logging.Nop{},
		HTTPClient: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	})
	return &Store{client, bucket, limit, timeout}, nil
}

// Never propagate SDK diagnostics containing object names or request URLs.
func failure(ctx context.Context, op string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var status interface{ HTTPStatusCode() int }
	if errors.As(err, &status) && status.HTTPStatusCode() > 0 {
		return fmt.Errorf("S3 %s: HTTP %d", op, status.HTTPStatusCode())
	}
	return fmt.Errorf("S3 %s failed", op)
}

func (s *Store) Preflight(ctx context.Context, _ string) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err := s.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &s.bucket})
	if err != nil {
		return failure(ctx, "bucket check", err)
	}
	return nil
}
func (s *Store) Claim(ctx context.Context, shard, id string) (func(), error) {
	return storage.ClaimKey(ctx, "s3://"+s.bucket+"/"+key(storage.Manifests, shard, id))
}

func key(kind, shard, id string) string { return "bronze/" + kind + "/" + shard + "/" + id + ".json" }

// Only NoSuchKey is a cache miss. Auth, bucket and transport errors stop the pool.
func (s *Store) get(ctx context.Context, k string, dst io.Writer, limit int64) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	obj, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &k})
	if err != nil {
		var missing *types.NoSuchKey
		if errors.As(err, &missing) {
			return 0, nil
		}
		return 0, failure(ctx, "read", err)
	}
	defer obj.Body.Close()
	if obj.ContentLength != nil && *obj.ContentLength > limit {
		return 0, errors.New("S3 object over limit")
	}
	r := io.LimitReader(obj.Body, limit)
	n, err := io.Copy(dst, r)
	if err != nil || (obj.ContentLength != nil && *obj.ContentLength != n) {
		return 0, failure(ctx, "read body", err)
	}
	if n == limit {
		var extra [1]byte
		if _, err := io.ReadFull(obj.Body, extra[:]); err != io.EOF {
			return 0, errors.New("S3 object over limit or incomplete")
		}
	}
	return n, nil
}

func (s *Store) Lookup(ctx context.Context, shard, id string) (storage.Manifest, bool, []byte, error) {
	var manifest, match bytes.Buffer
	_, err := s.get(ctx, key(storage.Manifests, shard, id), &manifest, 64<<10)
	if err != nil {
		return storage.Manifest{}, false, nil, err
	}
	m, valid := storage.ParseManifest(manifest.Bytes(), shard, id)
	_, err = s.get(ctx, key(storage.Matches, shard, id), &match, s.limit)
	return m, valid, match.Bytes(), err
}

func (s *Store) CheckTelemetry(ctx context.Context, shard, id string, want storage.Digest) (bool, error) {
	h := sha256.New()
	n, err := s.get(ctx, key(storage.Telemetry, shard, id), h, s.limit)
	return n == want.Bytes && hex.EncodeToString(h.Sum(nil)) == want.SHA256, err
}

func (s *Store) put(ctx context.Context, k string, raw []byte, contentType string) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: &s.bucket, Key: &k, Body: bytes.NewReader(raw), ContentType: &contentType})
	if err != nil {
		return failure(ctx, "write", err)
	}
	return nil
}

func (s *Store) Commit(ctx context.Context, match, telemetry []byte, m storage.Manifest) error {
	raw, err := json.Marshal(m)
	if err != nil {
		return errors.New("invalid Bronze manifest")
	}
	for _, part := range []struct {
		kind string
		body []byte
	}{
		{storage.Telemetry, telemetry}, {storage.Matches, match}, {storage.Manifests, append(raw, '\n')},
	} {
		if part.body == nil {
			continue
		}
		if err := s.put(ctx, key(part.kind, m.Shard, m.MatchID), part.body, "application/json"); err != nil {
			return err
		}
	}
	return nil
}

// PublishIDs records the normalized input of a fully successful collect run.
func (s *Store) PublishIDs(ctx context.Context, run string, raw []byte) error {
	k := "bronze/snapshots/" + run + "/ids.jsonl"
	return s.put(ctx, k, raw, "application/x-ndjson")
}
