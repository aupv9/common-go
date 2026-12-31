package httpclient

import (
	"net/http"

	"go.uber.org/fx"
)

func Module(opts ...Option) fx.Option {
	return fx.Module("httpclient",
		fx.Provide(func() *http.Client {
			return New(opts...)
		}),
	)
}
