package database

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Checker struct {
	name string
	pool *pgxpool.Pool
}

func NewChecker(pool *pgxpool.Pool, name string) *Checker {
	if name == "" {
		name = "database"
	}
	return &Checker{name: name, pool: pool}
}

func (c *Checker) Name() string { return c.name }

func (c *Checker) Check(ctx context.Context) error {
	if c.pool == nil {
		return fmt.Errorf("database: pool not initialized")
	}
	return c.pool.Ping(ctx)
}
