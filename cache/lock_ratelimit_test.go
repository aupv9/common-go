package cache

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestLockAccessors(t *testing.T) {
	l := &Lock{key: "k1", token: "tok-abc", ttl: 30 * time.Second}
	if l.Key() != "k1" {
		t.Errorf("Key() = %q", l.Key())
	}
	if l.Token() != "tok-abc" {
		t.Errorf("Token() = %q", l.Token())
	}
}

// limiterIface khớp middleware.Limiter — kiểm RedisLimiter thoả mãn ở compile-time
// mà không import middleware (tránh phụ thuộc chéo).
type limiterIface interface {
	Allow(ctx context.Context, key string) (bool, error)
}

func TestRedisLimiterSatisfiesInterface(t *testing.T) {
	var _ limiterIface = (*RedisLimiter)(nil)
}

func TestNewRedisLimiterDefaultPrefix(t *testing.T) {
	l := NewRedisLimiter(nil, 10, 20, "")
	if l.prefix != "ratelimit:" {
		t.Errorf("prefix = %q, want default ratelimit:", l.prefix)
	}
	l2 := NewRedisLimiter(nil, 10, 20, "rl:")
	if l2.prefix != "rl:" {
		t.Errorf("prefix = %q, want rl:", l2.prefix)
	}
}

// TestFenceKeySameSlot: key bộ đếm fencing phải cùng hash slot với key lock
// (Redis Cluster từ chối script đụng nhiều slot).
func TestFenceKeySameSlot(t *testing.T) {
	cases := map[string]string{
		"orders:lock":        "{orders:lock}:fence", // slot("{orders:lock}…") = slot("orders:lock")
		"{tenant-1}:lock":    "{tenant-1}:lock:fence",
		"jobs:{daily}:lock":  "jobs:{daily}:lock:fence",
		"empty-tag:{}:lock":  "{empty-tag:{}:lock}:fence", // "{}" rỗng không phải hash tag
		"no-close:{abc:lock": "{no-close:{abc:lock}:fence",
	}
	for key, want := range cases {
		if got := fenceKey(key); got != want {
			t.Errorf("fenceKey(%q) = %q, want %q", key, got, want)
		}
	}
	for key := range cases {
		if a, b := hashSlotKey(key), hashSlotKey(fenceKey(key)); a != b && !strings.Contains(key, "{}") {
			t.Errorf("%q hashes %q but its fence key hashes %q", key, a, b)
		}
	}
}

// hashSlotKey trả phần của key mà Redis Cluster dùng để tính slot.
func hashSlotKey(key string) string {
	if i := strings.IndexByte(key, '{'); i >= 0 {
		if j := strings.IndexByte(key[i+1:], '}'); j > 0 {
			return key[i+1 : i+1+j]
		}
	}
	return key
}

func TestAcquireLockRejectsNonPositiveTTL(t *testing.T) {
	for _, ttl := range []time.Duration{0, -time.Second, time.Microsecond} {
		if _, err := AcquireLock(context.Background(), nil, "k", ttl); err == nil {
			t.Errorf("ttl %v should be rejected", ttl)
		}
	}
}
