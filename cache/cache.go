// Package cache cung cấp client Redis production-ready (go-redis): pool tuning,
// tracing/metrics qua OTel (redisotel), health checker và distributed lock.
//
// Hỗ trợ standalone (1 addr), cluster (nhiều addr) và Sentinel (MasterName +
// địa chỉ các sentinel) qua UniversalClient; TLS và ACL (Username) cho Redis
// managed (ElastiCache, Azure Cache, Redis Cloud...).
//
//	rdb, err := cache.New(ctx, cache.Config{Addrs: []string{"localhost:6379"}})
//	rdb.Set(ctx, "k", "v", time.Minute)
package cache

import (
	"context"
	"crypto/tls"
	"fmt"
	"time"

	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"
)

// Config cấu hình client Redis.
type Config struct {
	// Addrs: 1 = standalone, nhiều = cluster; khi có MasterName là địa chỉ các
	// sentinel.
	Addrs []string
	// ClusterMode buộc dùng cluster client cả khi chỉ có một địa chỉ — vd
	// configuration endpoint của ElastiCache/MemoryStore cluster mode.
	ClusterMode bool

	Username string // ACL user (Redis 6+); rỗng = user "default"
	Password string
	DB       int // standalone và Sentinel; cluster luôn DB 0

	// MasterName bật chế độ Sentinel: client hỏi sentinel địa chỉ master hiện tại
	// và tự chuyển khi failover.
	MasterName string
	// SentinelUsername/SentinelPassword xác thực với chính sentinel (nếu sentinel
	// bật requirepass/ACL); khác với Username/Password của Redis.
	SentinelUsername string
	SentinelPassword string

	// TLS tới Redis (nil = không TLS). Dựng bằng tlsconfig.ClientConfig.Build.
	TLS *tls.Config

	PoolSize     int
	MinIdleConns int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration

	// Tracing bật redisotel (span + metrics).
	Tracing bool
}

// DefaultConfig trả cấu hình mặc định hợp lý.
func DefaultConfig() Config {
	return Config{
		Addrs:        []string{"localhost:6379"},
		PoolSize:     10,
		MinIdleConns: 2,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	}
}

// New tạo redis.UniversalClient theo Config, ping kiểm tra kết nối. Bật
// redisotel khi Config.Tracing = true. Kiểu client do go-redis chọn: MasterName
// → Sentinel (failover client), nhiều Addrs hoặc ClusterMode → cluster, còn lại
// → standalone.
func New(ctx context.Context, cfg Config) (redis.UniversalClient, error) {
	rdb := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:            cfg.Addrs,
		IsClusterMode:    cfg.ClusterMode,
		Username:         cfg.Username,
		Password:         cfg.Password,
		DB:               cfg.DB,
		MasterName:       cfg.MasterName,
		SentinelUsername: cfg.SentinelUsername,
		SentinelPassword: cfg.SentinelPassword,
		TLSConfig:        cfg.TLS,
		PoolSize:         cfg.PoolSize,
		MinIdleConns:     cfg.MinIdleConns,
		DialTimeout:      cfg.DialTimeout,
		ReadTimeout:      cfg.ReadTimeout,
		WriteTimeout:     cfg.WriteTimeout,
	})

	if cfg.Tracing {
		if err := redisotel.InstrumentTracing(rdb); err != nil {
			_ = rdb.Close()
			return nil, fmt.Errorf("cache: instrument tracing: %w", err)
		}
		if err := redisotel.InstrumentMetrics(rdb); err != nil {
			_ = rdb.Close()
			return nil, fmt.Errorf("cache: instrument metrics: %w", err)
		}
	}

	pingCtx := ctx
	if cfg.DialTimeout > 0 {
		var cancel context.CancelFunc
		pingCtx, cancel = context.WithTimeout(ctx, cfg.DialTimeout)
		defer cancel()
	}
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("cache: ping: %w", err)
	}

	return rdb, nil
}
