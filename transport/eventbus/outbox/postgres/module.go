package postgres

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/fx"

	"github.com/aupv9/common-go/transport/eventbus/outbox"
)

// Module cấp outbox.Store PostgreSQL dựng từ *pgxpool.Pool có sẵn trong graph
// (cần foundation.WithPostgres). Dùng cùng outbox.Module; foundation.WithOutbox
// gom sẵn cả hai.
//
// Đặt fx wiring ở đây (theo DB) thay vì ở package outbox để outbox lõi không phụ
// thuộc pgx — giống cách driver Kafka giữ eventbus lõi độc lập.
var Module = fx.Module("outbox-postgres",
	fx.Provide(func(pool *pgxpool.Pool) outbox.Store { return NewStore(pool) }),
)
