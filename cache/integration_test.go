//go:build integration

package cache_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/aupv9/common-go/cache"
)

func addrOrSkip(t *testing.T) string {
	t.Helper()
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR not set; skipping integration test")
	}
	return addr
}

func TestIntegrationSetGet(t *testing.T) {
	addr := addrOrSkip(t)
	ctx := context.Background()
	rdb, err := cache.New(ctx, cache.Config{Addrs: []string{addr}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer rdb.Close()

	if err := rdb.Set(ctx, "it:k", "v", time.Minute).Err(); err != nil {
		t.Fatalf("set: %v", err)
	}
	if got, _ := rdb.Get(ctx, "it:k").Result(); got != "v" {
		t.Errorf("get = %q, want v", got)
	}
}

func TestIntegrationLockLifecycle(t *testing.T) {
	addr := addrOrSkip(t)
	ctx := context.Background()
	rdb, err := cache.New(ctx, cache.Config{Addrs: []string{addr}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer rdb.Close()

	lock, err := cache.AcquireLock(ctx, rdb, "it:lock", 5*time.Second)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}

	if _, err := cache.AcquireLock(ctx, rdb, "it:lock", 5*time.Second); err == nil {
		t.Error("second acquire should fail while held")
	}

	if err := lock.Refresh(ctx); err != nil {
		t.Errorf("refresh: %v", err)
	}
	if err := lock.Release(ctx); err != nil {
		t.Errorf("release: %v", err)
	}

	lock2, err := cache.AcquireLock(ctx, rdb, "it:lock", time.Second)
	if err != nil {
		t.Errorf("re-acquire after release: %v", err)
	} else {
		_ = lock2.Release(ctx)
	}
}

func TestIntegrationRedisLimiter(t *testing.T) {
	addr := addrOrSkip(t)
	ctx := context.Background()
	rdb, err := cache.New(ctx, cache.Config{Addrs: []string{addr}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer rdb.Close()

	lim := cache.NewRedisLimiter(rdb, 1, 2, "it:rl:")
	a1, _ := lim.Allow(ctx, "u")
	a2, _ := lim.Allow(ctx, "u")
	a3, _ := lim.Allow(ctx, "u")
	if !a1 || !a2 {
		t.Errorf("first two allow = %v,%v want true,true", a1, a2)
	}
	if a3 {
		t.Error("third should be limited")
	}
}

func TestIntegrationFencingTokenIncreases(t *testing.T) {
	addr := addrOrSkip(t)
	ctx := context.Background()
	rdb, err := cache.New(ctx, cache.Config{Addrs: []string{addr}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer rdb.Close()
	key := fmt.Sprintf("it:fence:%d", time.Now().UnixNano())
	t.Cleanup(func() { rdb.Del(ctx, key, "{"+key+"}:fence") })

	first, err := cache.AcquireLock(ctx, rdb, key, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if _, err := cache.AcquireLock(ctx, rdb, key, time.Second); !errors.Is(err, cache.ErrLockNotAcquired) {
		t.Fatalf("second acquire = %v, want ErrLockNotAcquired", err)
	}
	time.Sleep(150 * time.Millisecond)

	second, err := cache.AcquireLock(ctx, rdb, key, time.Second)
	if err != nil {
		t.Fatalf("acquire after expiry: %v", err)
	}
	if second.Fence() != first.Fence()+1 {
		t.Errorf("fences = %d then %d; want strictly increasing by one", first.Fence(), second.Fence())
	}
	if err := first.Refresh(ctx); !errors.Is(err, cache.ErrLockLost) {
		t.Errorf("stale holder Refresh = %v, want ErrLockLost", err)
	}
	_ = second.Release(ctx)

	third, err := cache.AcquireLock(ctx, rdb, key, time.Second)
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	defer third.Release(ctx) //nolint:errcheck
	if third.Fence() <= second.Fence() {
		t.Errorf("fence after release = %d, want > %d", third.Fence(), second.Fence())
	}
}

func TestIntegrationACLUser(t *testing.T) {
	addr := addrOrSkip(t)
	ctx := context.Background()
	admin, err := cache.New(ctx, cache.Config{Addrs: []string{addr}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer admin.Close()
	user := fmt.Sprintf("it-user-%d", time.Now().UnixNano())
	if err := admin.Do(ctx, "ACL", "SETUSER", user, "on", ">it-pass", "~it:*", "+@all").Err(); err != nil {
		t.Skipf("ACL not supported: %v", err)
	}
	t.Cleanup(func() { admin.Do(ctx, "ACL", "DELUSER", user) })

	rdb, err := cache.New(ctx, cache.Config{Addrs: []string{addr}, Username: user, Password: "it-pass"})
	if err != nil {
		t.Fatalf("New with ACL user: %v", err)
	}
	defer rdb.Close()
	if who, err := rdb.Do(ctx, "ACL", "WHOAMI").Text(); err != nil || who != user {
		t.Errorf("WHOAMI = %q, %v; want %q", who, err, user)
	}
	if _, err := cache.New(ctx, cache.Config{Addrs: []string{addr}, Username: user, Password: "wrong"}); err == nil {
		t.Error("wrong password should fail")
	}
}
