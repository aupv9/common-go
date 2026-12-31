package httpclient

import (
	"net/http"
	"time"
)

type RetryPolicy func(req *http.Request, resp *http.Response, err error) bool

type options struct {
	timeout time.Duration

	maxIdleConns        int
	maxIdleConnsPerHost int
	maxConnsPerHost     int
	idleConnTimeout     time.Duration
	dialTimeout         time.Duration
	tlsHandshakeTimeout time.Duration

	maxRetries     int
	baseBackoff    time.Duration
	maxBackoff     time.Duration
	retryPolicy    RetryPolicy
	perAttemptTime time.Duration

	otel bool

	cbEnabled bool
	cb        CircuitBreakerConfig

	base http.RoundTripper
}

func defaultOptions() options {
	return options{
		timeout:             30 * time.Second,
		maxIdleConns:        100,
		maxIdleConnsPerHost: 10,
		maxConnsPerHost:     0,
		idleConnTimeout:     90 * time.Second,
		dialTimeout:         5 * time.Second,
		tlsHandshakeTimeout: 5 * time.Second,
		maxRetries:          2,
		baseBackoff:         100 * time.Millisecond,
		maxBackoff:          2 * time.Second,
		retryPolicy:         DefaultRetryPolicy,
		otel:                true,
	}
}

type Option func(*options)

func WithTimeout(d time.Duration) Option { return func(o *options) { o.timeout = d } }

func WithMaxIdleConns(n int) Option { return func(o *options) { o.maxIdleConns = n } }

func WithMaxIdleConnsPerHost(n int) Option { return func(o *options) { o.maxIdleConnsPerHost = n } }

func WithMaxConnsPerHost(n int) Option { return func(o *options) { o.maxConnsPerHost = n } }

func WithIdleConnTimeout(d time.Duration) Option { return func(o *options) { o.idleConnTimeout = d } }

func WithDialTimeout(d time.Duration) Option { return func(o *options) { o.dialTimeout = d } }

func WithRetry(maxRetries int, baseBackoff, maxBackoff time.Duration) Option {
	return func(o *options) {
		o.maxRetries = maxRetries
		o.baseBackoff = baseBackoff
		o.maxBackoff = maxBackoff
	}
}

func WithRetryPolicy(p RetryPolicy) Option { return func(o *options) { o.retryPolicy = p } }

func WithPerAttemptTimeout(d time.Duration) Option {
	return func(o *options) { o.perAttemptTime = d }
}

func WithNoRetry() Option { return func(o *options) { o.maxRetries = 0 } }

func WithoutOTel() Option { return func(o *options) { o.otel = false } }

func WithCircuitBreaker(cfg CircuitBreakerConfig) Option {
	return func(o *options) { o.cbEnabled = true; o.cb = cfg }
}

func WithBaseTransport(rt http.RoundTripper) Option {
	return func(o *options) { o.base = rt }
}
