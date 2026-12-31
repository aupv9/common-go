package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/aupv9/common-go/transport/eventbus/outbox"
)

const Schema = `
CREATE TABLE IF NOT EXISTS outbox_messages (
    id           BIGSERIAL PRIMARY KEY,
    topic        TEXT        NOT NULL,
    msg_key      BYTEA,
    payload      BYTEA       NOT NULL,
    headers      JSONB       NOT NULL DEFAULT '{}',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    attempts     INT         NOT NULL DEFAULT 0,
    last_error   TEXT,
    failed_at    TIMESTAMPTZ
);
ALTER TABLE outbox_messages ADD COLUMN IF NOT EXISTS attempts   INT NOT NULL DEFAULT 0;
ALTER TABLE outbox_messages ADD COLUMN IF NOT EXISTS last_error TEXT;
ALTER TABLE outbox_messages ADD COLUMN IF NOT EXISTS failed_at  TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_outbox_pending
    ON outbox_messages (id) WHERE published_at IS NULL AND failed_at IS NULL;
DROP INDEX IF EXISTS idx_outbox_unpublished;`

const orderingLockSQL = `SELECT pg_try_advisory_xact_lock((4242::bigint << 32) + 'outbox_messages'::regclass::oid::bigint)`

const maxErrorLen = 2000

type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func Save(ctx context.Context, db Execer, r outbox.Record) error {
	headers := r.Headers
	if headers == nil {
		headers = map[string]string{}
	}
	hJSON, err := json.Marshal(headers)
	if err != nil {
		return fmt.Errorf("outbox: marshal headers: %w", err)
	}
	_, err = db.Exec(ctx,
		`INSERT INTO outbox_messages (topic, msg_key, payload, headers) VALUES ($1, $2, $3, $4)`,
		r.Topic, r.Key, r.Value, hJSON)
	if err != nil {
		return fmt.Errorf("outbox: insert: %w", err)
	}
	return nil
}

type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

type Store struct {
	db         Beginner
	concurrent bool
}

var (
	_ outbox.Store  = (*Store)(nil)
	_ outbox.Purger = (*Store)(nil)
)

type StoreOption func(*Store)

func WithConcurrentRelays() StoreOption { return func(s *Store) { s.concurrent = true } }

func NewStore(db Beginner, opts ...StoreOption) *Store {
	s := &Store{db: db}
	for _, o := range opts {
		o(s)
	}
	return s
}

func (s *Store) ProcessPending(ctx context.Context, limit int, handle outbox.HandleFunc) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("outbox: begin: %w", err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx)) //nolint:errcheck

	if !s.concurrent {
		var acquired bool
		if err := tx.QueryRow(ctx, orderingLockSQL).Scan(&acquired); err != nil {
			return 0, fmt.Errorf("outbox: ordering lock: %w", err)
		}
		if !acquired {
			return 0, nil
		}
	}

	msgs, err := lockPending(ctx, tx, limit)
	if err != nil {
		return 0, err
	}

	published := 0
	var handleErr error
	for _, m := range msgs {
		herr := handle(ctx, m)
		sql, args := `UPDATE outbox_messages SET published_at = now() WHERE id = $1`, []any{m.ID}
		switch {
		case herr == nil:
			published++
		case errors.Is(herr, outbox.ErrQuarantine):
			sql = `UPDATE outbox_messages SET failed_at = now(), attempts = attempts + 1, last_error = $2 WHERE id = $1`
			args = append(args, truncate(herr.Error()))
		default:
			sql = `UPDATE outbox_messages SET attempts = attempts + 1, last_error = $2 WHERE id = $1`
			args = append(args, truncate(herr.Error()))
			handleErr = herr
		}
		if _, err := tx.Exec(ctx, sql, args...); err != nil {
			return 0, fmt.Errorf("outbox: update id=%s: %w", m.ID, err)
		}
		if handleErr != nil {
			break
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("outbox: commit: %w", err)
	}
	return published, handleErr
}

func (s *Store) PurgePublished(ctx context.Context, before time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	return s.execInTx(ctx,
		`DELETE FROM outbox_messages WHERE id IN (
		     SELECT id FROM outbox_messages WHERE published_at < $1 ORDER BY id LIMIT $2)`,
		before, limit)
}

func (s *Store) Requeue(ctx context.Context, ids ...string) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	nums := make([]int64, len(ids))
	for i, id := range ids {
		n, err := strconv.ParseInt(id, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("outbox: invalid message id %q: %w", id, err)
		}
		nums[i] = n
	}
	return s.execInTx(ctx,
		`UPDATE outbox_messages SET failed_at = NULL, attempts = 0, last_error = NULL
		  WHERE id = ANY($1) AND failed_at IS NOT NULL`, nums)
}

func (s *Store) execInTx(ctx context.Context, sql string, args ...any) (int, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("outbox: begin: %w", err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx)) //nolint:errcheck
	tag, err := tx.Exec(ctx, sql, args...)
	if err != nil {
		return 0, fmt.Errorf("outbox: exec: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("outbox: commit: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

func lockPending(ctx context.Context, tx pgx.Tx, limit int) ([]outbox.Message, error) {
	rows, err := tx.Query(ctx,
		`SELECT id, topic, msg_key, payload, headers, attempts
		   FROM outbox_messages
		  WHERE published_at IS NULL AND failed_at IS NULL
		  ORDER BY id
		  LIMIT $1
		  FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, fmt.Errorf("outbox: query: %w", err)
	}
	defer rows.Close()

	var msgs []outbox.Message
	for rows.Next() {
		var (
			id   int64
			m    outbox.Message
			hRaw []byte
		)
		if err := rows.Scan(&id, &m.Topic, &m.Key, &m.Value, &hRaw, &m.Attempts); err != nil {
			return nil, fmt.Errorf("outbox: scan: %w", err)
		}
		_ = json.Unmarshal(hRaw, &m.Headers)
		m.ID = strconv.FormatInt(id, 10)
		msgs = append(msgs, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: rows: %w", err)
	}
	return msgs, nil
}

func truncate(s string) string {
	if len(s) <= maxErrorLen {
		return s
	}
	cut := maxErrorLen
	for cut > 0 && (s[cut]&0xC0) == 0x80 {
		cut--
	}
	return s[:cut]
}
