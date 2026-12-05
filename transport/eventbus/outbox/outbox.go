// Package outbox triển khai transactional outbox cho eventbus: message được ghi
// vào kho outbox TRONG CÙNG transaction nghiệp vụ (atomic với thay đổi dữ liệu),
// rồi Relay nền publish ra eventbus và đánh dấu đã gửi. Đảm bảo at-least-once mà
// không mất message khi publish lỗi/crash (consumer phải idempotent).
//
// Package này KHÔNG phụ thuộc DB: Relay chỉ làm việc qua interface Store. Phần
// gắn với DB (schema, ghi trong transaction, khoá + đánh dấu) nằm ở package con
// theo DB, vd outbox/postgres. Đổi DB = viết Store mới rồi chạy
// outboxtest.RunStoreContract để chắc nó giữ đúng hợp đồng.
//
// Message không bao giờ publish được (vd quá lớn — lỗi bọc eventbus.ErrPermanent)
// được CÁCH LY: Store giữ lại nhưng không giao nữa, các message sau tiếp tục
// chạy. Lỗi tạm thời (broker sập) vẫn dừng batch để giữ thứ tự.
//
//	// trong transaction nghiệp vụ (PostgreSQL):
//	tx, _ := pool.Begin(ctx)
//	// ... ghi dữ liệu nghiệp vụ ...
//	postgres.Save(ctx, tx, outbox.Record{Topic: "orders.created", Value: payload})
//	tx.Commit(ctx)
//
//	// nền (qua foundation.WithOutbox): Relay lấy message chưa publish từ Store
//	// → Publisher.Publish → Store đánh dấu đã publish.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Record là một message chờ publish.
type Record struct {
	Topic   string
	Key     []byte
	Value   []byte
	Headers map[string]string
}

// Message là một Record đã lưu trong outbox, kèm ID do Store cấp (duy nhất trong
// store; dùng để log/truy vết) và số lần publish đã thất bại trước đó.
type Message struct {
	ID       string
	Attempts int
	Record
}

// ErrQuarantine đánh dấu lỗi mà handle trả về để yêu cầu Store CÁCH LY message:
// không giao lại nữa (giữ lại để điều tra/gửi lại thủ công) và xử lý tiếp các
// message sau trong batch. Dùng Quarantine để bọc lỗi gốc.
var ErrQuarantine = errors.New("outbox: message quarantined")

// Quarantine bọc err để handle yêu cầu Store cách ly message hiện tại.
func Quarantine(err error) error {
	return fmt.Errorf("%w: %w", ErrQuarantine, err)
}

// HandleFunc xử lý (thường là publish) một message; trả nil = xử lý xong và
// message được phép đánh dấu đã publish.
type HandleFunc func(ctx context.Context, m Message) error

// Store là kho lưu outbox — phần DUY NHẤT phụ thuộc DB. Relay chỉ biết Store nên
// đổi DB chỉ cần một Store mới (xem outbox/postgres).
//
// Mọi implementation phải giữ hợp đồng sau (outboxtest.RunStoreContract kiểm):
//   - Thứ tự: message được giao cho handle theo thứ tự ghi.
//   - Không giao trùng giữa các relay chạy song song: message đang được một lời
//     gọi xử lý phải bị khoá/ẩn với lời gọi khác (vd FOR UPDATE SKIP LOCKED).
//   - Publish-then-mark: chỉ đánh dấu đã publish SAU KHI handle trả nil.
//   - handle trả lỗi bọc ErrQuarantine → message bị cách ly (không bao giờ giao
//     lại qua ProcessPending) và batch chạy tiếp.
//   - handle trả lỗi khác → tăng Attempts của message, dừng batch; message đó và
//     các message sau giữ trạng thái chưa publish để lượt sau thử lại, còn các
//     message đã xử lý trước nó vẫn được đánh dấu.
//   - Crash giữa publish và đánh dấu → message có thể bị publish lại
//     (at-least-once); consumer phải idempotent.
type Store interface {
	// ProcessPending lấy tối đa limit message chưa publish (không tính message đã
	// cách ly), gọi handle lần lượt và cập nhật trạng thái theo hợp đồng trên.
	// Trả số message đã đánh dấu publish; err là lỗi của handle (đã dừng batch)
	// hoặc lỗi của chính Store. Lỗi cách ly không được trả ra.
	ProcessPending(ctx context.Context, limit int, handle HandleFunc) (int, error)
}

// Purger là phần TUỲ CHỌN của Store: xoá message ĐÃ publish trước mốc before,
// tối đa limit message mỗi lần gọi; không bao giờ xoá message chưa publish hay
// đã cách ly. Relay gọi định kỳ khi bật retention (WithRetention) để kho không
// phình vô hạn.
type Purger interface {
	PurgePublished(ctx context.Context, before time.Time, limit int) (int, error)
}
