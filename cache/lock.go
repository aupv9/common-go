package cache

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

var ErrLockNotAcquired = errors.New("cache: lock not acquired")

var ErrLockLost = errors.New("cache: lock lost")

type Lock struct {
	rdb   redis.UniversalClient
	key   string
	token string
	fence int64
	ttl   time.Duration
}

func (l *Lock) Token() string { return l.token }

func (l *Lock) Fence() int64 { return l.fence }

func (l *Lock) Key() string { return l.key }

var acquireScript = redis.NewScript(`
if redis.call("set", KEYS[1], ARGV[1], "NX", "PX", ARGV[2]) then
	return redis.call("incr", KEYS[2])
end
return 0`)

var releaseScript = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("del", KEYS[1])
else
	return 0
end`)

var refreshScript = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("pexpire", KEYS[1], ARGV[2])
else
	return 0
end`)

func AcquireLock(ctx context.Context, rdb redis.UniversalClient, key string, ttl time.Duration) (*Lock, error) {
	if ttl < time.Millisecond {
		return nil, fmt.Errorf("cache: lock ttl must be at least 1ms, got %v", ttl)
	}
	token, err := newToken()
	if err != nil {
		return nil, err
	}
	fence, err := acquireScript.Run(ctx, rdb, []string{key, fenceKey(key)}, token, ttl.Milliseconds()).Int64()
	if err != nil {
		return nil, err
	}
	if fence == 0 {
		return nil, ErrLockNotAcquired
	}
	return &Lock{rdb: rdb, key: key, token: token, fence: fence, ttl: ttl}, nil
}

func fenceKey(key string) string {
	if i := strings.IndexByte(key, '{'); i >= 0 {
		if j := strings.IndexByte(key[i+1:], '}'); j > 0 {
			return key + ":fence"
		}
	}
	return "{" + key + "}:fence"
}

func (l *Lock) Release(ctx context.Context) error {
	return releaseScript.Run(ctx, l.rdb, []string{l.key}, l.token).Err()
}

func (l *Lock) Refresh(ctx context.Context) error {
	res, err := refreshScript.Run(ctx, l.rdb, []string{l.key}, l.token, l.ttl.Milliseconds()).Int64()
	if err != nil {
		return err
	}
	if res == 0 {
		return ErrLockLost
	}
	return nil
}

func (l *Lock) Watchdog(ctx context.Context, onLost func(error)) (stop func()) {
	interval := l.ttl / 3
	if interval <= 0 {
		interval = time.Second
	}
	wctx, cancel := context.WithCancel(ctx)
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-wctx.Done():
				return
			case <-ticker.C:
				if err := l.Refresh(wctx); err != nil {
					if onLost != nil {
						onLost(err)
					}
					return
				}
			}
		}
	}()
	return cancel
}

func newToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
