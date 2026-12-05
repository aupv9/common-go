package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"go.uber.org/fx"

	"github.com/aupv9/common-go/config"
	"github.com/aupv9/common-go/health"
	"github.com/aupv9/common-go/tlsconfig"
	"github.com/aupv9/common-go/transport/eventbus"
)

// clients gom Publisher/Subscriber đã dựng cùng Config dùng cho health check.
type clients struct {
	cfg Config
	pub *Publisher
	sub *Subscriber
}

// Module cung cấp eventbus.Publisher + eventbus.Subscriber (driver Kafka) dựng
// từ *config.AppConfig, đăng ký health checker "eventbus" vào readiness, và đóng
// cả hai khi shutdown qua lifecycle. Cấu hình TLS/SASL sai → fail startup.
//
// Đặt fx wiring ở đây (driver) thay vì ở package eventbus để eventbus core giữ
// nguyên không phụ thuộc fx/kafka — tránh import cycle.
//
// opts cho phép tinh chỉnh Config sau khi map từ AppConfig (vd gán SASL tuỳ biến
// như AWS MSK IAM).
func Module(opts ...func(*Config)) fx.Option {
	return fx.Module("eventbus",
		fx.Provide(func(lc fx.Lifecycle, cfg *config.AppConfig, log *slog.Logger) (*clients, error) {
			kcfg, err := configFromApp(cfg)
			if err != nil {
				return nil, err
			}
			for _, o := range opts {
				o(&kcfg)
			}
			if kcfg.TLS == nil && kcfg.SASL != nil && strings.EqualFold(kcfg.SASL.Name(), "PLAIN") {
				log.Warn("eventbus: SASL PLAIN without TLS sends credentials in cleartext; enable eventbus.tls")
			}

			c := &clients{cfg: kcfg, pub: NewPublisher(kcfg), sub: NewSubscriber(kcfg, log)}
			lc.Append(fx.Hook{
				OnStop: func(_ context.Context) error {
					log.Info("closing eventbus")
					_ = c.sub.Close()
					return c.pub.Close()
				},
			})
			return c, nil
		}),
		fx.Provide(func(c *clients) eventbus.Publisher { return c.pub }),
		fx.Provide(func(c *clients) eventbus.Subscriber { return c.sub }),
		fx.Invoke(func(reg *health.Registry, c *clients) {
			reg.Register(NewChecker(c.cfg, c.sub))
		}),
	)
}

// configFromApp map cấu hình eventbus từ AppConfig sang Config của driver, dựng
// TLS và SASL (mật khẩu hỗ trợ file:/path).
func configFromApp(cfg *config.AppConfig) (Config, error) {
	e := cfg.EventBus
	kc := DefaultConfig()
	if brokers := config.SplitList(e.Brokers); len(brokers) > 0 {
		kc.Brokers = brokers
	}
	if e.RetryMax > 0 {
		kc.RetryMax = e.RetryMax
	}
	if e.RetryBackoff > 0 {
		kc.RetryBackoff = e.RetryBackoff
	}
	if e.DLQSuffix != "" {
		kc.DLQSuffix = e.DLQSuffix
	}
	if e.Concurrency > 0 {
		kc.Concurrency = e.Concurrency
	}
	if e.RetrySuffix != "" {
		kc.RetrySuffix = e.RetrySuffix
	}
	if e.AsyncRetryDelay > 0 {
		kc.AsyncRetryDelay = e.AsyncRetryDelay
	}
	if e.DialTimeout > 0 {
		kc.DialTimeout = e.DialTimeout
	}
	if e.BatchTimeout > 0 {
		kc.BatchTimeout = e.BatchTimeout
	}
	kc.CommitInterval = e.CommitInterval
	kc.DLQEnabled = e.DLQEnabled
	kc.AsyncRetry = e.AsyncRetry
	kc.Tracing = cfg.Otel.Enabled

	tlsCfg, err := tlsconfig.ClientConfig{
		Enabled:            e.TLS.Enabled,
		CAFile:             e.TLS.CAFile,
		CertFile:           e.TLS.CertFile,
		KeyFile:            e.TLS.KeyFile,
		ServerName:         e.TLS.ServerName,
		InsecureSkipVerify: e.TLS.InsecureSkipVerify,
	}.Build()
	if err != nil {
		return Config{}, fmt.Errorf("eventbus tls: %w", err)
	}
	kc.TLS = tlsCfg

	password, err := config.ResolveSecret(e.SASL.Password)
	if err != nil {
		return Config{}, fmt.Errorf("eventbus sasl: %w", err)
	}
	mech, err := NewSASLMechanism(SASLConfig{Mechanism: e.SASL.Mechanism, Username: e.SASL.Username, Password: password})
	if err != nil {
		return Config{}, err
	}
	kc.SASL = mech
	return kc, nil
}
