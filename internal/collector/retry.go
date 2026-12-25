package collector

import (
	"context"
	"errors"
	"math/rand"
	"time"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/limiter"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
)

const (
	maxAttempts      = 3 // per request, including the first
	firstBackoff     = time.Second
	maxJitter        = 500 * time.Millisecond
	rateLimitBackoff = time.Minute // after a 429 without usable headers
	// maxRateLimitWait is the longest a 429 may hold a worker. Beyond it the
	// request fails instead of being sent earlier than the server allows.
	maxRateLimitWait = time.Hour
)

func randomJitter() time.Duration { return time.Duration(rand.Int63n(int64(maxJitter) + 1)) }

type retrier struct {
	clock  limiter.Clock
	jitter func() time.Duration
}

// do calls request until it succeeds, fails for good or has used all attempts,
// and returns how many calls followed the first. If ctx ends while a retry
// would still have been possible, the error is ctx.Err().
func (r retrier) do(ctx context.Context, request func() error) (retries int, err error) {
	for backoff := firstBackoff; ; backoff *= 2 {
		err := request()
		if err == nil {
			return retries, nil
		}
		var fetchErr *pubg.Error
		if !errors.As(err, &fetchErr) {
			return retries, err
		}
		if ctx.Err() != nil && (fetchErr.Transient() || fetchErr.Reason == pubg.ReasonCanceled) {
			return retries, ctx.Err()
		}
		if !fetchErr.Transient() || retries == maxAttempts-1 {
			return retries, err
		}
		wait := backoff + r.jitter()
		if fetchErr.Reason == pubg.ReasonRateLimited {
			wait = rateLimitBackoff
			if !fetchErr.RetryAt.IsZero() {
				wait = fetchErr.RetryAt.Sub(r.clock.Now())
			}
			if wait > maxRateLimitWait {
				return retries, err
			}
		}
		if err := r.clock.Sleep(ctx, wait); err != nil {
			return retries, err
		}
		retries++
	}
}

// Samples lists sample matches within the quota of one API key. Use a single
// Samples per key and process, because the quota is counted here.
type Samples struct {
	client *pubg.SamplesClient
	quota  *limiter.Limiter
	retry  retrier
}

// NewSamples returns a client limited to limiter.DefaultRequests per
// limiter.DefaultWindow, or less if the server says so.
func NewSamples(apiKey string, opts Options) (*Samples, error) {
	opts = opts.withDefaults()
	quota := limiter.New(limiter.DefaultRequests, limiter.DefaultWindow, opts.Clock)
	clientOpts := opts.client()
	clientOpts.OnResponse = quota.Observe
	// A 429 is about the key, so it holds every request and not only its own
	// retry, which may never come.
	clientOpts.OnRateLimited = func(retryAt time.Time) {
		if retryAt.IsZero() {
			retryAt = opts.Clock.Now().Add(rateLimitBackoff)
		}
		quota.Block(retryAt)
	}
	client, err := pubg.NewSamplesClient(apiKey, clientOpts)
	if err != nil {
		return nil, err
	}
	return &Samples{client: client, quota: quota, retry: retrier{clock: opts.Clock, jitter: opts.Jitter}}, nil
}

// MatchIDs is pubg.SamplesClient.MatchIDs with quota and retries. Every attempt
// counts towards the quota.
func (s *Samples) MatchIDs(ctx context.Context, shard string, createdAtStart time.Time) (ids []string, err error) {
	// Past this check every granted request is sent, so quota sees it end.
	if err := discovery.ValidateComponent("shard", shard); err != nil {
		return nil, err
	}
	_, err = s.retry.do(ctx, func() error {
		if err := s.quota.Wait(ctx); err != nil {
			return err
		}
		var err error
		ids, err = s.client.MatchIDs(ctx, shard, createdAtStart)
		return err
	})
	return ids, err
}
