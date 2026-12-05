package outbox

import (
	"context"
	"log/slog"

	"go.uber.org/fx"

	"github.com/aupv9/common-go/transport/eventbus"
)

// Module cung cấp *Relay (dựng từ Store + eventbus.Publisher có sẵn trong graph)
// và chạy vòng relay nền theo lifecycle. Store do module của DB cấp — vd
// postgres.Module; foundation.WithOutbox gom sẵn cả hai cho PostgreSQL.
//
// OnStop huỷ vòng relay và CHỜ nó dừng hẳn (trong hạn của stop context) trước
// khi các hook sau đóng pool DB và publisher.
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
