package httpclient

import (
	"net"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

func New(opts ...Option) *http.Client {
	o := defaultOptions()
	for _, opt := range opts {
		opt(&o)
	}

	base := o.base
	if base == nil {
		base = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   o.dialTimeout,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:   true,
			MaxIdleConns:        o.maxIdleConns,
			MaxIdleConnsPerHost: o.maxIdleConnsPerHost,
			MaxConnsPerHost:     o.maxConnsPerHost,
			IdleConnTimeout:     o.idleConnTimeout,
			TLSHandshakeTimeout: o.tlsHandshakeTimeout,
		}
		if o.otel {
			base = otelhttp.NewTransport(base)
		}
	}

	rt := base
	if (o.maxRetries > 0 && o.retryPolicy != nil) || o.perAttemptTime > 0 {
		rt = &retryTransport{
			base:        base,
			maxRetries:  o.maxRetries,
			baseBackoff: o.baseBackoff,
			maxBackoff:  o.maxBackoff,
			policy:      o.retryPolicy,
			perAttempt:  o.perAttemptTime,
		}
	}
	if o.cbEnabled {
		rt = newCBTransport(rt, o.cb)
	}

	return &http.Client{
		Transport: rt,
		Timeout:   o.timeout,
	}
}
