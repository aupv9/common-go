package httpserver

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/fx"

	"github.com/aupv9/common-go/config"
	"github.com/aupv9/common-go/health"
	"github.com/aupv9/common-go/logger"
	"github.com/aupv9/common-go/response"
	"github.com/aupv9/common-go/tlsconfig"
)

func Module(opts ...Option) fx.Option {
	return fx.Module("httpserver",
		fx.Provide(func(cfg *config.AppConfig, log *slog.Logger) (*Server, error) {
			base := optionsFromConfig(cfg)
			return New(log, append(base, opts...)...)
		}),
		fx.Provide(func(s *Server) *gin.Engine { return s.Engine() }),
		fx.Invoke(setupResponseMeta),
		fx.Invoke(mountRoutes),
		fx.Invoke(run),
	)
}

func optionsFromConfig(cfg *config.AppConfig) []Option {
	mode := gin.ReleaseMode
	if cfg.App.Env == "local" {
		mode = gin.DebugMode
	}
	opts := []Option{
		WithAddr(cfg.Server.Host, cfg.Server.Port),
		WithReadTimeout(cfg.Server.ReadTimeout),
		WithWriteTimeout(cfg.Server.WriteTimeout),
		WithShutdownTimeout(cfg.Server.ShutdownTimeout),
		WithMode(mode),
	}
	if cfg.Otel.Enabled {
		opts = append(opts, WithTracing(cfg.App.Name))
	}
	if proxies := config.SplitList(cfg.Server.TrustedProxies); len(proxies) > 0 {
		opts = append(opts, WithTrustedProxies(proxies...))
	}
	if cfg.Server.TLS.Enabled {
		opts = append(opts, WithTLS(tlsconfig.Config{
			Enabled:      true,
			CertFile:     cfg.Server.TLS.CertFile,
			KeyFile:      cfg.Server.TLS.KeyFile,
			ClientCAFile: cfg.Server.TLS.ClientCAFile,
		}))
	}
	return opts
}

func setupResponseMeta() {
	response.SetMetaFunc(func(r *http.Request) *response.Meta {
		if r == nil {
			return nil
		}
		ctx := r.Context()
		rid := logger.RequestIDFromContext(ctx)
		tid := traceIDFromContext(ctx)
		if rid == "" && tid == "" {
			return nil
		}
		return &response.Meta{RequestID: rid, TraceID: tid}
	})
}

func traceIDFromContext(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return sc.TraceID().String()
}

func mountRoutes(s *Server, reg *health.Registry, lvl *logger.LevelControl, log *slog.Logger) {
	e := s.Engine()
	e.GET("/healthz", gin.WrapF(reg.LivenessHandler()))
	e.GET("/readyz", gin.WrapF(reg.ReadinessHandler()))
	e.GET("/info", gin.WrapF(reg.InfoHandler()))

	switch {
	case len(s.opts.adminGuards) > 0:
		admin := e.Group("/admin", s.opts.adminGuards...)
		admin.Any("/loglevel", gin.WrapF(lvl.Handler()))
	case s.opts.adminInsecure:
		log.Warn("admin endpoints mounted WITHOUT protection (WithInsecureAdmin); do not use in production")
		admin := e.Group("/admin")
		admin.Any("/loglevel", gin.WrapF(lvl.Handler()))
	default:
		log.Info("admin endpoints disabled; enable with WithAdminGuard (or WithInsecureAdmin for local)")
	}
}

func run(lc fx.Lifecycle, s *Server, reg *health.Registry, log *slog.Logger) {
	reg.OnDrain(func() { s.http.SetKeepAlivesEnabled(false) })
	lc.Append(fx.Hook{
		OnStart: func(_ context.Context) error {
			lis, err := s.Listen()
			if err != nil {
				return err
			}
			go func() {
				if err := s.Serve(lis); err != nil {
					log.Error("http server exited with error", slog.Any("error", err))
				}
			}()
			return nil
		},
		OnStop: func(ctx context.Context) error {
			if err := reg.Drain(ctx); err != nil {
				log.Warn("http server drain interrupted", slog.Any("error", err))
			}
			return s.Shutdown(ctx)
		},
	})
}
