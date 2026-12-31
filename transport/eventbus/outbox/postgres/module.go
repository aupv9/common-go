package postgres

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/fx"

	"github.com/aupv9/common-go/transport/eventbus/outbox"
)

var Module = fx.Module("outbox-postgres",
	fx.Provide(func(pool *pgxpool.Pool) outbox.Store { return NewStore(pool) }),
)
