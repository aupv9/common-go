package outbox

import (
	"context"
	"log/slog"

	"go.uber.org/fx"

	"github.com/aupv9/common-go/transport/eventbus"
)

func Module(opts ...Option) fx.Option {
	return fx.Module("outbox",
		fx.Provide(func(store Store, pub eventbus.Publisher, log *slog.Logger) *Relay {
			return NewRelay(store, pub, log, opts...)
		}),
		fx.Invoke(func(lc fx.Lifecycle, r *Relay) {
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			lc.Append(fx.Hook{
				OnStart: func(context.Context) error {
					go func() {
						defer close(done)
						r.Run(ctx)
					}()
					return nil
				},
				OnStop: func(stopCtx context.Context) error {
					cancel()
					select {
					case <-done:
						return nil
					case <-stopCtx.Done():
						return stopCtx.Err()
					}
				},
			})
		}),
	)
}
