package grpcserver

import (
	"time"

	"google.golang.org/grpc"

	"github.com/aupv9/common-go/health"
	"github.com/aupv9/common-go/tlsconfig"
)

type options struct {
	host            string
	port            int
	reflection      bool
	tracing         bool
	shutdownTimeout time.Duration
	maxRecvMsgSize  int
	maxSendMsgSize  int

	extraUnary  []grpc.UnaryServerInterceptor
	extraStream []grpc.StreamServerInterceptor
	serverOpts  []grpc.ServerOption

	tls tlsconfig.Config

	errorDomain string
	registry    *health.Registry
}

func defaultOptions() options {
	return options{
		host:            "0.0.0.0",
		port:            9090,
		reflection:      true,
		tracing:         false,
		shutdownTimeout: 10 * time.Second,
	}
}

type Option func(*options)

func WithAddr(host string, port int) Option {
	return func(o *options) { o.host = host; o.port = port }
}

func WithPort(port int) Option { return func(o *options) { o.port = port } }

func WithReflection(enabled bool) Option { return func(o *options) { o.reflection = enabled } }

func WithTracing(enabled bool) Option { return func(o *options) { o.tracing = enabled } }

func WithShutdownTimeout(d time.Duration) Option { return func(o *options) { o.shutdownTimeout = d } }

func WithMaxRecvMsgSize(n int) Option { return func(o *options) { o.maxRecvMsgSize = n } }

func WithMaxSendMsgSize(n int) Option { return func(o *options) { o.maxSendMsgSize = n } }

func WithUnaryInterceptor(i ...grpc.UnaryServerInterceptor) Option {
	return func(o *options) { o.extraUnary = append(o.extraUnary, i...) }
}

func WithStreamInterceptor(i ...grpc.StreamServerInterceptor) Option {
	return func(o *options) { o.extraStream = append(o.extraStream, i...) }
}

func WithServerOption(opt ...grpc.ServerOption) Option {
	return func(o *options) { o.serverOpts = append(o.serverOpts, opt...) }
}

func WithErrorDomain(domain string) Option { return func(o *options) { o.errorDomain = domain } }

func WithHealthRegistry(reg *health.Registry) Option {
	return func(o *options) { o.registry = reg }
}

func WithTLS(cfg tlsconfig.Config) Option {
	return func(o *options) { o.tls = cfg }
}
