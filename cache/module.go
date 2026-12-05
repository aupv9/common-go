package cache

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/fx"

	"github.com/aupv9/common-go/config"
	"github.com/aupv9/common-go/health"
	"github.com/aupv9/common-go/tlsconfig"
)

// Module cung cấp redis.UniversalClient dựng từ *config.AppConfig: tạo + ping
// lúc khởi động (fail fast), đăng ký health checker, đóng client khi shutdown.
//
// opts là option bổ sung áp lên Config sau khi map từ AppConfig.
func Module(opts ...func(*Config)) fx.Option {
	return fx.Module("cache",
		fx.Provide(func(lc fx.Lifecycle, cfg *config.AppConfig, log *slog.Logger) (redis.UniversalClient, error) {
			c, err := configFromApp(cfg)
			if err != nil {
				return nil, err
			}
			for _, o := range opts {
				o(&c)
			}

			startCtx, cancel := context.WithTimeout(context.Background(), startupTimeout(c.DialTimeout))
			defer cancel()
			rdb, err := New(startCtx, c)
			if err != nil {
				return nil, err
			}

			lc.Append(fx.Hook{
				OnStop: func(_ context.Context) error {
					log.Info("closing cache client")
					return rdb.Close()
				},
			})
			return rdb, nil
		}),
		fx.Invoke(func(reg *health.Registry, rdb redis.UniversalClient) {
			reg.Register(NewChecker(rdb, "cache"))
		}),
	)
}

// startupTimeout trả timeout khởi tạo lúc start (gấp đôi dialTimeout, tối thiểu 10s).
func startupTimeout(dialTimeout time.Duration) time.Duration {
	d := dialTimeout * 2
	if d < 10*time.Second {
		return 10 * time.Second
	}
	return d
}

// configFromApp map cấu hình cache từ AppConfig sang Config của package. Addrs
// nhận cả dạng CSV từ env (APP_CACHE__ADDRS="h1:6379,h2:6379"); mật khẩu hỗ trợ
// file:/path. Cấu hình TLS sai → lỗi (fail startup).
func configFromApp(cfg *config.AppConfig) (Config, error) {
	c := cfg.Cache
	tlsCfg, err := tlsconfig.ClientConfig{
		Enabled:            c.TLS.Enabled,
		CAFile:             c.TLS.CAFile,
		CertFile:           c.TLS.CertFile,
		KeyFile:            c.TLS.KeyFile,
		ServerName:         c.TLS.ServerName,
		InsecureSkipVerify: c.TLS.InsecureSkipVerify,
	}.Build()
	if err != nil {
		return Config{}, fmt.Errorf("cache: tls: %w", err)
	}
	return Config{
		Addrs:            config.SplitList(c.Addrs),
		ClusterMode:      c.ClusterMode,
		Username:         c.Username,
		Password:         config.ResolveSecretOr(c.Password),
		DB:               c.DB,
		MasterName:       c.MasterName,
		SentinelUsername: c.SentinelUsername,
		SentinelPassword: config.ResolveSecretOr(c.SentinelPassword),
		TLS:              tlsCfg,
		PoolSize:         c.PoolSize,
		MinIdleConns:     c.MinIdleConns,
		DialTimeout:      c.DialTimeout,
		ReadTimeout:      c.ReadTimeout,
		WriteTimeout:     c.WriteTimeout,
		Tracing:          cfg.Otel.Enabled,
	}, nil
}
