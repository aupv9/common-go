// Package outboxtest hỗ trợ test cho outbox: MemoryStore (Store trong bộ nhớ,
// không cần DB) và RunStoreContract (bộ test hợp đồng mà mọi Store
// implementation — Postgres hôm nay, DB khác sau này — phải pass).
package outboxtest

import (
	"context"
	"strconv"
	"sync"

	"github.com/aupv9/common-go/transport/eventbus/outbox"
)

// MemoryStore là outbox.Store trong bộ nhớ: dùng để unit test Relay hoặc code
// service mà không cần DB, đồng thời là bản tham chiếu của hợp đồng Store. Không
// bền vững — KHÔNG dùng cho production.
type MemoryStore struct {
	mu        sync.Mutex
	nextID    int64
	pending   []outbox.Message // theo thứ tự ghi
	inFlight  map[string]bool  // đang được một ProcessPending giữ (≈ row lock)
	published []outbox.Message
}

var _ outbox.Store = (*MemoryStore)(nil)

// NewMemoryStore tạo MemoryStore rỗng.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{inFlight: map[string]bool{}}
}

// Save ghi record vào kho (tương đương postgres.Save đã commit) và trả ID cấp cho nó.
func (s *MemoryStore) Save(r outbox.Record) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	id := strconv.FormatInt(s.nextID, 10)
	s.pending = append(s.pending, outbox.Message{ID: id, Record: cloneRecord(r)})
	return id
}

// Pending trả số message chưa publish.
func (s *MemoryStore) Pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending)
}

// Published trả bản sao các message đã đánh dấu publish, theo thứ tự đánh dấu.
func (s *MemoryStore) Published() []outbox.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]outbox.Message, len(s.published))
	for i, m := range s.published {
		out[i] = outbox.Message{ID: m.ID, Record: cloneRecord(m.Record)}
	}
	return out
}

// ProcessPending giữ đúng hợp đồng outbox.Store: giành tối đa limit message chưa
// publish và chưa bị lời gọi khác giữ (≈ SKIP LOCKED), gọi handle theo thứ tự
// ghi, đánh dấu những message handle thành công và dừng ở lỗi đầu tiên.
func (s *MemoryStore) ProcessPending(ctx context.Context, limit int, handle outbox.HandleFunc) (int, error) {
	if limit <= 0 {
		return 0, nil
	}

	s.mu.Lock()
	var batch []outbox.Message
	for _, m := range s.pending {
		if len(batch) == limit {
			break
		}
		if s.inFlight[m.ID] {
			continue
		}
		s.inFlight[m.ID] = true
		// Giao bản sao: handle (vd Publisher) có thể sửa Headers.
		batch = append(batch, outbox.Message{ID: m.ID, Record: cloneRecord(m.Record)})
	}
	s.mu.Unlock()

	done := 0
	var handleErr error
	for _, m := range batch {
		if handleErr = handle(ctx, m); handleErr != nil {
			break
		}
		done++
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for i, m := range batch {
		delete(s.inFlight, m.ID)
		if i < done {
			s.markPublished(m.ID)
		}
	}
	return done, handleErr
}

// markPublished chuyển message id từ pending sang published (gọi khi giữ mu).
func (s *MemoryStore) markPublished(id string) {
	for i, m := range s.pending {
		if m.ID == id {
			s.published = append(s.published, m)
			s.pending = append(s.pending[:i], s.pending[i+1:]...)
			return
		}
	}
}

// cloneRecord sao chép sâu Record để kho không chia sẻ slice/map với caller.
func cloneRecord(r outbox.Record) outbox.Record {
	out := outbox.Record{Topic: r.Topic}
	if r.Key != nil {
		out.Key = append([]byte(nil), r.Key...)
	}
	if r.Value != nil {
		out.Value = append([]byte(nil), r.Value...)
	}
	if r.Headers != nil {
		out.Headers = make(map[string]string, len(r.Headers))
		for k, v := range r.Headers {
			out.Headers[k] = v
		}
	}
	return out
}
