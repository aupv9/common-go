package httpserver

import (
	"time"

	"github.com/gin-gonic/gin"

	"github.com/aupv9/common-go/tlsconfig"
	"github.com/aupv9/common-go/transport/httpserver/middleware"
)

type options struct {
	host            string
	port            int
	readTimeout     time.Duration
	writeTimeout    time.Duration
	idleTimeout     time.Duration
	shutdownTimeout time.Duration
	requestTimeout  time.Duration

	mode string

	tracingEnabled bool
	serviceName    string

	corsEnabled  bool
	cors         middleware.CORSConfig
	logSkipPaths []string

	securityHeaders bool
	hsts            bool
	bodyLimit       int64
	gzipEnabled     bool
	gzipLevel       int
	rateLimitOn     bool
	rateLimit       middleware.RateLimitConfig

	tls tlsconfig.Config

	extra []gin.HandlerFunc

	adminGuards   []gin.HandlerFunc
	adminInsecure bool

	trustedProxies []string
}

func defaultOptions() options {
	return options{
		host:            "0.0.0.0",
		port:            8080,
		readTimeout:     15 * time.Second,
		writeTimeout:    15 * time.Second,
		idleTimeout:     60 * time.Second,
		shutdownTimeout: 10 * time.Second,
		requestTimeout:  0,
		mode:            gin.ReleaseMode,
		corsEnabled:     false,
		cors:            middleware.DefaultCORSConfig(),
		logSkipPaths:    []string{"/healthz", "/readyz"},
	}
}

type Option func(*options)

func WithAddr(host string, port int) Option {
	return func(o *options) { o.host = host; o.port = port }
}

func WithPort(port int) Option { return func(o *options) { o.port = port } }

func WithReadTimeout(d time.Duration) Option { return func(o *options) { o.readTimeout = d } }

func WithWriteTimeout(d time.Duration) Option { return func(o *options) { o.writeTimeout = d } }

func WithIdleTimeout(d time.Duration) Option { return func(o *options) { o.idleTimeout = d } }

func WithShutdownTimeout(d time.Duration) Option { return func(o *options) { o.shutdownTimeout = d } }

func WithRequestTimeout(d time.Duration) Option { return func(o *options) { o.requestTimeout = d } }

func WithMode(mode string) Option { return func(o *options) { o.mode = mode } }

func WithTracing(serviceName string) Option {
	return func(o *options) { o.tracingEnabled = true; o.serviceName = serviceName }
}

func WithCORS(cfg middleware.CORSConfig) Option {
	return func(o *options) { o.corsEnabled = true; o.cors = cfg }
}

func WithLogSkipPaths(paths ...string) Option {
	return func(o *options) { o.logSkipPaths = paths }
}

func WithMiddleware(mw ...gin.HandlerFunc) Option {
	return func(o *options) { o.extra = append(o.extra, mw...) }
}

func WithSecurityHeaders(hsts bool) Option {
	return func(o *options) { o.securityHeaders = true; o.hsts = hsts }
}

func WithBodyLimit(maxBytes int64) Option {
	return func(o *options) { o.bodyLimit = maxBytes }
}

func WithGzip(level int) Option {
	return func(o *options) { o.gzipEnabled = true; o.gzipLevel = level }
}

func WithRateLimit(cfg middleware.RateLimitConfig) Option {
	return func(o *options) { o.rateLimitOn = true; o.rateLimit = cfg }
}

func WithTLS(cfg tlsconfig.Config) Option {
	return func(o *options) { o.tls = cfg }
}

func WithAdminGuard(guards ...gin.HandlerFunc) Option {
	return func(o *options) { o.adminGuards = append(o.adminGuards, guards...) }
}

func WithInsecureAdmin() Option {
	return func(o *options) { o.adminInsecure = true }
}

func WithTrustedProxies(cidrs ...string) Option {
	return func(o *options) { o.trustedProxies = append(o.trustedProxies, cidrs...) }
}
