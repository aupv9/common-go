package kafka

import (
	"context"
	"errors"
	"fmt"
)

type Checker struct {
	cfg Config
	sub *Subscriber
}

func NewChecker(cfg Config, sub *Subscriber) *Checker {
	return &Checker{cfg: cfg, sub: sub}
}

func (c *Checker) Name() string { return "eventbus" }

func (c *Checker) Check(ctx context.Context) error {
	if c.sub != nil {
		if err := c.sub.consumerHealth(); err != nil {
			return err
		}
	}

	d := c.cfg.dialer()
	lastErr := errors.New("no brokers configured")
	for _, broker := range c.cfg.Brokers {
		conn, err := d.DialContext(ctx, "tcp", broker)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		lastErr = err
	}
	return fmt.Errorf("eventbus: no broker reachable: %w", lastErr)
}
