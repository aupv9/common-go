package httpserver

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"

	"github.com/gin-contrib/gzip"
	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"

	"github.com/aupv9/common-go/transport/httpserver/middleware"
)

type Server struct {
	opts   options
	log    *slog.Logger
	engine *gin.Engine
	http   *http.Server
}

func New(log *slog.Logger, opts ...Option) (*Server, error) {
	if log == nil {
		return nil, fmt.Errorf("httpserver: logger is required")
	}
	o := defaultOptions()
	for _, opt := range opts {
		opt(&o)
	}

	gin.SetMode(o.mode)
	engine := gin.New()

	if err := engine.SetTrustedProxies(o.trustedProxies); err != nil {
		return nil, fmt.Errorf("httpserver: trusted proxies: %w", err)
	}

	engine.Use(
		middleware.ContextLogger(log),
		middleware.RequestID(),
	)
	if o.tracingEnabled {
		engine.Use(otelgin.Middleware(o.serviceName))
	}
	engine.Use(
		middleware.Recovery(),
		middleware.AccessLog(o.logSkipPaths...),
	)
	if o.securityHeaders {
		engine.Use(middleware.SecurityHeaders(o.hsts))
	}
	if o.gzipEnabled {
		engine.Use(gzip.Gzip(o.gzipLevel))
	}
	if o.bodyLimit > 0 {
		engine.Use(middleware.BodyLimit(o.bodyLimit))
	}
	if o.rateLimitOn {
		engine.Use(middleware.RateLimit(o.rateLimit))
	}
	if o.requestTimeout > 0 {
		engine.Use(middleware.Timeout(o.requestTimeout))
	}
	if o.corsEnabled {
		engine.Use(middleware.CORS(o.cors))
	}
	if len(o.extra) > 0 {
		engine.Use(o.extra...)
	}

	tlsCfg, err := o.tls.Build()
	if err != nil {
		return nil, err
	}

	addr := net.JoinHostPort(o.host, fmt.Sprintf("%d", o.port))
	srv := &Server{
		opts:   o,
		log:    log,
		engine: engine,
		http: &http.Server{
			Addr:         addr,
			Handler:      engine,
			ReadTimeout:  o.readTimeout,
			WriteTimeout: o.writeTimeout,
			IdleTimeout:  o.idleTimeout,
			TLSConfig:    tlsCfg,
		},
	}
	return srv, nil
}

func (s *Server) Engine() *gin.Engine { return s.engine }

func (s *Server) Addr() string { return s.http.Addr }

func (s *Server) Listen() (net.Listener, error) {
	lis, err := net.Listen("tcp", s.http.Addr)
	if err != nil {
		return nil, fmt.Errorf("httpserver: listen %s: %w", s.http.Addr, err)
	}
	return lis, nil
}

func (s *Server) Serve(lis net.Listener) error {
	tls := s.http.TLSConfig != nil
	s.log.Info("http server starting", slog.String("addr", s.http.Addr), slog.Bool("tls", tls))

	var err error
	if tls {
		err = s.http.ServeTLS(lis, "", "")
	} else {
		err = s.http.Serve(lis)
	}
	if err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("httpserver: serve: %w", err)
	}
	return nil
}

func (s *Server) Start() error {
	lis, err := s.Listen()
	if err != nil {
		return err
	}
	return s.Serve(lis)
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.log.Info("http server stopping")
	shutdownCtx, cancel := context.WithTimeout(ctx, s.opts.shutdownTimeout)
	defer cancel()
	if err := s.http.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("httpserver: shutdown: %w", err)
	}
	return nil
}
