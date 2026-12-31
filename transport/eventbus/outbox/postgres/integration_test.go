//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aupv9/common-go/transport/eventbus"
	"github.com/aupv9/common-go/transport/eventbus/outbox"
	"github.com/aupv9/common-go/transport/eventbus/outbox/outboxtest"
	"github.com/aupv9/common-go/transport/eventbus/outbox/postgres"
)

func newTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := newEmptyPool(t)
	if _, err := pool.Exec(context.Background(), postgres.Schema); err != nil {
		t.Fatalf("schema: %v", err)
	}
	return pool
}

func newEmptyPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("TEST_POSTGRES_DSN not set")
	}
	ctx := context.Background()
	schema := fmt.Sprintf("outbox_it_%d", time.Now().UnixNano())

	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		_ = admin.Close(context.Background())
	})

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func saveCommitted(t *testing.T, pool *pgxpool.Pool, records ...outbox.Record) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	for _, r := range records {
		if err := postgres.Save(ctx, tx, r); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func TestStoreContract(t *testing.T) {
	pool := newTestPool(t)
	store := postgres.NewStore(pool)
	outboxtest.RunStoreContract(t, func(t *testing.T) outboxtest.Harness {
		if _, err := pool.Exec(context.Background(), "TRUNCATE outbox_messages RESTART IDENTITY"); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		return outboxtest.Harness{
			Store: store,
			Save:  func(t *testing.T, records ...outbox.Record) { saveCommitted(t, pool, records...) },
		}
	})
}

func TestSaveIsAtomicWithBusinessTx(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := postgres.Save(ctx, tx, outbox.Record{Topic: "rolled.back", Value: []byte("v")}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	n, err := postgres.NewStore(pool).ProcessPending(ctx, 10, func(context.Context, outbox.Message) error { return nil })
	if err != nil || n != 0 {
		t.Fatalf("ProcessPending = %d, %v; want 0 (message rolled back with tx)", n, err)
	}
}

type memPublisher struct {
	mu     sync.Mutex
	topics []string
}

func (m *memPublisher) Publish(_ context.Context, topic string, _ eventbus.Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.topics = append(m.topics, topic)
	return nil
}

func (m *memPublisher) Close() error { return nil }

func TestRelayEndToEnd(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	saveCommitted(t, pool, outbox.Record{Topic: "it.topic", Value: []byte("v")})

	pub := &memPublisher{}
	relay := outbox.NewRelay(postgres.NewStore(pool), pub, slog.New(slog.NewTextHandler(io.Discard, nil)))
	n, err := relay.RelayOnce(ctx)
	if err != nil || n != 1 || len(pub.topics) != 1 || pub.topics[0] != "it.topic" {
		t.Fatalf("RelayOnce = %d, %v; topics %v", n, err, pub.topics)
	}
	if n, _ := relay.RelayOnce(ctx); n != 0 {
		t.Errorf("second RelayOnce = %d, want 0 (already published)", n)
	}
}
