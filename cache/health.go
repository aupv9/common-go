package cache

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

type Checker struct {
	name string
	rdb  redis.UniversalClient
}

func NewChecker(rdb redis.UniversalClient, name string) *Checker {
	if name == "" {
		name = "cache"
	}
	return &Checker{name: name, rdb: rdb}
}

func (c *Checker) Name() string { return c.name }

func (c *Checker) Check(ctx context.Context) error {
	if c.rdb == nil {
		return fmt.Errorf("cache: client not initialized")
	}
	return c.rdb.Ping(ctx).Err()
}
