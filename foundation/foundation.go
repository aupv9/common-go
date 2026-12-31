package foundation

import (
	"log/slog"

	"go.uber.org/fx"
	"go.uber.org/fx/fxevent"

	"github.com/aupv9/common-go/auth"
	"github.com/aupv9/common-go/cache"
	"github.com/aupv9/common-go/client/httpclient"
	"github.com/aupv9/common-go/config"
	"github.com/aupv9/common-go/database"
	"github.com/aupv9/common-go/health"
	"github.com/aupv9/common-go/logger"
	"github.com/aupv9/common-go/observability"
	"github.com/aupv9/common-go/transport/eventbus/driver/kafka"
	"github.com/aupv9/common-go/transport/eventbus/outbox"
	outboxpg "github.com/aupv9/common-go/transport/eventbus/outbox/postgres"
	"github.com/aupv9/common-go/transport/grpcserver"
	"github.com/aupv9/common-go/transport/httpserver"
)

func Core(configOpts ...config.Option) fx.Option {
	return fx.Options(
		config.Provide(configOpts...),
		logger.Module,
		observability.Module,
		health.Module,
		fx.WithLogger(func(l *slog.Logger) fxevent.Logger {
			return &fxevent.SlogLogger{Logger: l}
		}),
	)
}

func WithHTTP(opts ...httpserver.Option) fx.Option {
	return httpserver.Module(opts...)
}

func WithHTTPClient(opts ...httpclient.Option) fx.Option {
	return httpclient.Module(opts...)
}

func WithPostgres(opts ...func(*database.Config)) fx.Option {
	return database.Module(opts...)
}

func WithGRPC(opts ...grpcserver.Option) fx.Option {
	return grpcserver.Module(opts...)
}

func WithEventBus(opts ...func(*kafka.Config)) fx.Option {
	return kafka.Module(opts...)
}

func WithAuth() fx.Option {
	return auth.Module
}

func WithCache(opts ...func(*cache.Config)) fx.Option {
	return cache.Module(opts...)
}

func WithOutbox(opts ...outbox.Option) fx.Option {
	return fx.Options(
		outboxpg.Module,
		outbox.Module(opts...),
	)
}
