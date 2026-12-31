package middleware

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/time/rate"

	apperrors "github.com/aupv9/common-go/errors"
	"github.com/aupv9/common-go/response"
)

type Limiter interface {
	Allow(ctx context.Context, key string) (bool, error)
}

type RateLimitConfig struct {
	RPS        float64
	Burst      int
	KeyFunc    func(*gin.Context) string
	TTL        time.Duration
	Context    context.Context
	Limiter    Limiter
	FailClosed bool
}

func RateLimit(cfg RateLimitConfig) gin.HandlerFunc {
	if cfg.KeyFunc == nil {
		cfg.KeyFunc = func(c *gin.Context) string { return c.ClientIP() }
	}

	if cfg.Limiter != nil {
		return rateLimitWith(cfg, cfg.Limiter.Allow)
	}

	if cfg.TTL <= 0 {
		cfg.TTL = 10 * time.Minute
	}
	ctx := cfg.Context
	if ctx == nil {
		ctx = context.Background()
	}
	store := newLimiterStore(ctx, rate.Limit(cfg.RPS), cfg.Burst, cfg.TTL)
	return rateLimitWith(cfg, func(_ context.Context, key string) (bool, error) {
		return store.get(key).Allow(), nil
	})
}

func rateLimitWith(cfg RateLimitConfig, allow func(context.Context, string) (bool, error)) gin.HandlerFunc {
	return func(c *gin.Context) {
		key := cfg.KeyFunc(c)
		ok, err := allow(c.Request.Context(), key)
		if err != nil {
			if cfg.FailClosed {
				rejectRateLimited(c)
				return
			}
			c.Next()
			return
		}
		if !ok {
			rejectRateLimited(c)
			return
		}
		c.Next()
	}
}

func rejectRateLimited(c *gin.Context) {
	c.Abort()
	c.Header("Retry-After", "1")
	response.Error(c.Writer, c.Request,
		apperrors.New(apperrors.KindUnavailable, "RATE_LIMITED", "too many requests").
			WithHTTPStatus(http.StatusTooManyRequests))
}

type limiterStore struct {
	mu       sync.Mutex
	limiters map[string]*entry
	r        rate.Limit
	b        int
	ttl      time.Duration
}

type entry struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

func newLimiterStore(ctx context.Context, r rate.Limit, b int, ttl time.Duration) *limiterStore {
	s := &limiterStore{
		limiters: make(map[string]*entry),
		r:        r,
		b:        b,
		ttl:      ttl,
	}
	go s.janitor(ctx)
	return s
}

func (s *limiterStore) get(key string) *rate.Limiter {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.limiters[key]
	if !ok {
		e = &entry{limiter: rate.NewLimiter(s.r, s.b)}
		s.limiters[key] = e
	}
	e.lastSeen = time.Now()
	return e.limiter
}

func (s *limiterStore) janitor(ctx context.Context) {
	ticker := time.NewTicker(s.ttl)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cutoff := time.Now().Add(-s.ttl)
			s.mu.Lock()
			for k, e := range s.limiters {
				if e.lastSeen.Before(cutoff) {
					delete(s.limiters, k)
				}
			}
			s.mu.Unlock()
		}
	}
}
