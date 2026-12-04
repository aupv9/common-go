// Package postgres là outbox.Store cho PostgreSQL (pgx): schema bảng outbox,
// Save ghi message trong transaction nghiệp vụ, và Store.ProcessPending dùng
// SELECT ... FOR UPDATE SKIP LOCKED để nhiều instance relay chạy song song không
// tranh cùng row.
//
//	tx, _ := pool.Begin(ctx)
//	// ... ghi dữ liệu nghiệp vụ ...
//	postgres.Save(ctx, tx, outbox.Record{Topic: "orders.created", Value: payload})
//	tx.Commit(ctx)
package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/aupv9/common-go/transport/eventbus/outbox"
)

// Schema là DDL tạo bảng outbox (idempotent). Đưa vào migration của service.
const Schema = `
CREATE TABLE IF NOT EXISTS outbox_messages (
    id           BIGSERIAL PRIMARY KEY,
    topic        TEXT        NOT NULL,
    msg_key      BYTEA,
    payload      BYTEA       NOT NULL,
    headers      JSONB       NOT NULL DEFAULT '{}',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox_messages (id) WHERE published_at IS NULL;`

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

// Store là outbox.Store trên bảng outbox_messages.
type Store struct {
	db Beginner
}

var _ outbox.Store = (*Store)(nil)

// NewStore tạo Store dùng db (thường là *pgxpool.Pool).
func NewStore(db Beginner) *Store { return &Store{db: db} }

// ProcessPending khoá tối đa limit row chưa publish (FOR UPDATE SKIP LOCKED,
// theo thứ tự id) trong một transaction, gọi handle cho từng row và đánh dấu
// published_at ngay sau khi handle thành công. handle lỗi → dừng, COMMIT các row
// đã đánh dấu (row lỗi và các row sau mở khoá, chờ lượt sau) rồi trả lỗi đó.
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

	msgs, err := lockPending(ctx, tx, limit)
	if err != nil {
		return 0, err
	}

	marked := 0
	var handleErr error
	for _, m := range msgs {
		if handleErr = handle(ctx, m); handleErr != nil {
			break
		}
		if _, err := tx.Exec(ctx, `UPDATE outbox_messages SET published_at = now() WHERE id = $1`, m.ID); err != nil {
			// Transaction Postgres đã hỏng sau lỗi → rollback; message vừa publish
			// sẽ được publish lại lượt sau (at-least-once).
			return 0, fmt.Errorf("outbox: mark id=%s: %w", m.ID, err)
		}
		marked++
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("outbox: commit: %w", err)
	}
	return marked, handleErr
}

// lockPending đọc và khoá tối đa limit row chưa publish theo thứ tự id.
func lockPending(ctx context.Context, tx pgx.Tx, limit int) ([]outbox.Message, error) {
	rows, err := tx.Query(ctx,
		`SELECT id, topic, msg_key, payload, headers
		   FROM outbox_messages
		  WHERE published_at IS NULL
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
			rec  outbox.Record
			hRaw []byte
		)
		if err := rows.Scan(&id, &rec.Topic, &rec.Key, &rec.Value, &hRaw); err != nil {
			return nil, fmt.Errorf("outbox: scan: %w", err)
		}
		// Header do Save ghi luôn là JSON object string→string. Nếu row bị sửa tay
		// thành kiểu khác thì vẫn publish với phần decode được, thay vì trả lỗi
		// khiến một row hỏng chặn cả hàng đợi mãi mãi.
		_ = json.Unmarshal(hRaw, &rec.Headers)
		msgs = append(msgs, outbox.Message{ID: strconv.FormatInt(id, 10), Record: rec})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: rows: %w", err)
	}
	return msgs, nil
}
