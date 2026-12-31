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

func startupTimeout(dialTimeout time.Duration) time.Duration {
	d := dialTimeout * 2
	if d < 10*time.Second {
		return 10 * time.Second
	}
	return d
}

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
