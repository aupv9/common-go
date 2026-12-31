package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/aupv9/common-go/transport/eventbus"
)

const (
	defaultBatchSize = 100
	defaultInterval  = time.Second
	defaultRetention = 7 * 24 * time.Hour
	purgeEvery       = time.Minute
	purgeBatch       = 1000
)

type Relay struct {
	store       Store
	pub         eventbus.Publisher
	log         *slog.Logger
	batch       int
	interval    time.Duration
	maxAttempts int
	retention   time.Duration
	lastPurge   time.Time
}

type Option func(*Relay)

func WithBatchSize(n int) Option { return func(r *Relay) { r.batch = n } }

func WithInterval(d time.Duration) Option { return func(r *Relay) { r.interval = d } }

func WithMaxAttempts(n int) Option { return func(r *Relay) { r.maxAttempts = n } }

func WithRetention(d time.Duration) Option { return func(r *Relay) { r.retention = d } }

func NewRelay(store Store, pub eventbus.Publisher, log *slog.Logger, opts ...Option) *Relay {
	r := &Relay{
		store:     store,
		pub:       pub,
		log:       log,
		batch:     defaultBatchSize,
		interval:  defaultInterval,
		retention: defaultRetention,
	}
	for _, o := range opts {
		o(r)
	}
	if r.batch <= 0 {
		r.batch = defaultBatchSize
	}
	if r.interval <= 0 {
		r.interval = defaultInterval
	}
	return r
}

func (r *Relay) Run(ctx context.Context) {
	if _, ok := r.store.(Purger); r.retention > 0 && !ok {
		r.log.InfoContext(ctx, "outbox store does not support purging; published messages are kept")
	}
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.drain(ctx)
			r.maybePurge(ctx)
		}
	}
}

func (r *Relay) drain(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := r.RelayOnce(ctx)
		if err != nil {
			r.log.ErrorContext(ctx, "outbox relay error", slog.Int("published", n), slog.Any("error", err))
			return
		}
		if n > 0 {
			r.log.DebugContext(ctx, "outbox relayed", slog.Int("count", n))
		}
		if n < r.batch {
			return
		}
	}
}

func (r *Relay) RelayOnce(ctx context.Context) (int, error) {
	return r.store.ProcessPending(ctx, r.batch, r.publish)
}

func (r *Relay) publish(ctx context.Context, m Message) error {
	msg := eventbus.Message{Key: m.Key, Value: m.Value, Headers: m.Headers}
	err := r.pub.Publish(ctx, m.Topic, msg)
	if err == nil {
		return nil
	}
	attempt := m.Attempts + 1
	if errors.Is(err, eventbus.ErrPermanent) || (r.maxAttempts > 0 && attempt >= r.maxAttempts) {
		r.log.ErrorContext(ctx, "outbox message quarantined; it will not be retried until requeued",
			slog.String("id", m.ID), slog.String("topic", m.Topic),
			slog.Int("attempts", attempt), slog.Any("error", err))
		return Quarantine(fmt.Errorf("publish id=%s topic=%s: %w", m.ID, m.Topic, err))
	}
	return fmt.Errorf("outbox: publish id=%s topic=%s attempt=%d: %w", m.ID, m.Topic, attempt, err)
}

func (r *Relay) maybePurge(ctx context.Context) {
	if r.retention <= 0 || time.Since(r.lastPurge) < purgeEvery {
		return
	}
	if _, ok := r.store.(Purger); !ok {
		return
	}
	r.lastPurge = time.Now()
	n, err := r.PurgeOnce(ctx)
	if err != nil {
		r.log.ErrorContext(ctx, "outbox purge error", slog.Int("purged", n), slog.Any("error", err))
		return
	}
	if n > 0 {
		r.log.InfoContext(ctx, "outbox purged published messages", slog.Int("count", n), slog.Duration("retention", r.retention))
	}
}

func (r *Relay) PurgeOnce(ctx context.Context) (int, error) {
	p, ok := r.store.(Purger)
	if !ok || r.retention <= 0 {
		return 0, nil
	}
	before := time.Now().Add(-r.retention)
	total := 0
	for ctx.Err() == nil {
		n, err := p.PurgePublished(ctx, before, purgeBatch)
		total += n
		if err != nil {
			return total, fmt.Errorf("outbox: purge: %w", err)
		}
		if n < purgeBatch {
			break
		}
	}
	return total, nil
}
