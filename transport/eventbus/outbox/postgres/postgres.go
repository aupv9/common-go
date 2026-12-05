// Package postgres là outbox.Store cho PostgreSQL (pgx): schema bảng outbox,
// Save ghi message trong transaction nghiệp vụ, và Store.ProcessPending dùng
// SELECT ... FOR UPDATE SKIP LOCKED. Mặc định chỉ MỘT relay chạy tại một thời
// điểm trên toàn cluster (advisory lock) để giữ thứ tự message theo key khi
// service chạy nhiều replica.
//
//	tx, _ := pool.Begin(ctx)
//	// ... ghi dữ liệu nghiệp vụ ...
//	postgres.Save(ctx, tx, outbox.Record{Topic: "orders.created", Value: payload})
//	tx.Commit(ctx)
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

// Schema là DDL của bảng outbox — idempotent và tự nâng cấp bảng tạo từ phiên
// bản trước (thêm cột attempts/last_error/failed_at, thay index). Đưa vào
// migration của service; chạy lại nhiều lần đều an toàn.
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

// orderingLockSQL giành advisory lock theo transaction cho bảng outbox (khoá tự
// nhả khi commit/rollback). Key = hằng namespace << 32 + OID của bảng, nên mỗi
// bảng (mỗi schema) có khoá riêng.
const orderingLockSQL = `SELECT pg_try_advisory_xact_lock((4242::bigint << 32) + 'outbox_messages'::regclass::oid::bigint)`

// maxErrorLen giới hạn độ dài last_error lưu vào DB.
const maxErrorLen = 2000

// Execer là phần giao của pgx.Tx và pgxpool.Pool mà Save cần — cho phép gọi Save
// bằng transaction nghiệp vụ (khuyến nghị) hoặc pool trực tiếp.
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Save chèn một record vào bảng outbox dùng db (thường là pgx.Tx của transaction
// nghiệp vụ để đảm bảo atomic với thay đổi dữ liệu).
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

// Beginner mở transaction — *pgxpool.Pool và *pgx.Conn đều thoả mãn.
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Store là outbox.Store (kèm outbox.Purger) trên bảng outbox_messages.
type Store struct {
	db         Beginner
	concurrent bool
}

var (
	_ outbox.Store  = (*Store)(nil)
	_ outbox.Purger = (*Store)(nil)
)

// StoreOption tinh chỉnh Store.
type StoreOption func(*Store)

// WithConcurrentRelays cho phép nhiều relay (nhiều replica) xử lý song song các
// lô message khác nhau: throughput cao hơn nhưng message cùng key có thể ra
// eventbus SAI THỨ TỰ. Chỉ dùng khi consumer không cần thứ tự.
func WithConcurrentRelays() StoreOption { return func(s *Store) { s.concurrent = true } }

// NewStore tạo Store dùng db (thường là *pgxpool.Pool).
func NewStore(db Beginner, opts ...StoreOption) *Store {
	s := &Store{db: db}
	for _, o := range opts {
		o(s)
	}
	return s
}

// ProcessPending, trong một transaction:
//  1. giành advisory lock thứ tự (trừ khi WithConcurrentRelays) — relay khác
//     đang giữ thì trả (0, nil);
//  2. khoá tối đa limit row chưa publish và chưa cách ly (FOR UPDATE SKIP LOCKED,
//     theo thứ tự id);
//  3. gọi handle từng row: thành công → published_at; lỗi bọc
//     outbox.ErrQuarantine → failed_at (cách ly) và chạy tiếp; lỗi khác → tăng
//     attempts, lưu last_error rồi dừng;
//  4. COMMIT mọi cập nhật đã làm.
func (s *Store) ProcessPending(ctx context.Context, limit int, handle outbox.HandleFunc) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("outbox: begin: %w", err)
	}
	// Rollback sau Commit là no-op; tách khỏi ctx để connection được trả về pool
	// sạch sẽ cả khi ctx đã huỷ (vd lúc shutdown).
	defer tx.Rollback(context.WithoutCancel(ctx)) //nolint:errcheck

	if !s.concurrent {
		var acquired bool
		if err := tx.QueryRow(ctx, orderingLockSQL).Scan(&acquired); err != nil {
			return 0, fmt.Errorf("outbox: ordering lock: %w", err)
		}
		if !acquired {
			return 0, nil // relay ở instance khác đang xử lý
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
			// Transaction Postgres đã hỏng sau lỗi → rollback; message vừa publish
			// sẽ được publish lại lượt sau (at-least-once).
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

// PurgePublished xoá tối đa limit row đã publish trước before (cũ nhất trước).
// Row chưa publish hoặc đã cách ly (published_at IS NULL) không bị đụng tới.
func (s *Store) PurgePublished(ctx context.Context, before time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	return s.execInTx(ctx,
		`DELETE FROM outbox_messages WHERE id IN (
		     SELECT id FROM outbox_messages WHERE published_at < $1 ORDER BY id LIMIT $2)`,
		before, limit)
}

// Requeue đưa message đã cách ly về hàng đợi (xoá failed_at, reset attempts và
// last_error) để relay publish lại — dùng sau khi đã sửa nguyên nhân (vd tăng
// giới hạn kích thước message, sửa tên topic). Message giữ id cũ nên được
// publish trước các message mới hơn. Trả số message được đưa lại.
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

// execInTx chạy một câu lệnh trong transaction riêng, trả số row bị ảnh hưởng.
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

// lockPending đọc và khoá tối đa limit row chưa publish, chưa cách ly, theo id.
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
		// Header do Save ghi luôn là JSON object string→string. Nếu row bị sửa tay
		// thành kiểu khác thì vẫn publish với phần decode được, thay vì trả lỗi
		// khiến một row hỏng chặn cả hàng đợi mãi mãi.
		_ = json.Unmarshal(hRaw, &m.Headers)
		m.ID = strconv.FormatInt(id, 10)
		msgs = append(msgs, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: rows: %w", err)
	}
	return msgs, nil
}

// truncate cắt chuỗi lỗi về tối đa maxErrorLen byte (không cắt giữa ký tự UTF-8).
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
