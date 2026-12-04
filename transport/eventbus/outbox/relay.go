package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/aupv9/common-go/transport/eventbus"
)

// Giá trị mặc định của Relay.
const (
	defaultBatchSize = 100
	defaultInterval  = time.Second
)

// Relay định kỳ lấy message chưa publish từ Store và publish ra eventbus. Logic
// khoá/đánh dấu nằm trong Store; Relay chỉ lo vòng lặp, publish và log nên dùng
// chung được cho mọi DB.
type Relay struct {
	store    Store
	pub      eventbus.Publisher
	log      *slog.Logger
	batch    int
	interval time.Duration
}

// Option tinh chỉnh Relay.
type Option func(*Relay)

// WithBatchSize đặt số message xử lý mỗi vòng (mặc định 100; <= 0 giữ mặc định).
func WithBatchSize(n int) Option { return func(r *Relay) { r.batch = n } }

// WithInterval đặt chu kỳ poll (mặc định 1s; <= 0 giữ mặc định).
func WithInterval(d time.Duration) Option { return func(r *Relay) { r.interval = d } }

// NewRelay tạo Relay đọc từ store và publish qua pub.
func NewRelay(store Store, pub eventbus.Publisher, log *slog.Logger, opts ...Option) *Relay {
	r := &Relay{store: store, pub: pub, log: log, batch: defaultBatchSize, interval: defaultInterval}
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

// Run lặp poll tới khi ctx huỷ.
func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if n, err := r.RelayOnce(ctx); err != nil {
				r.log.ErrorContext(ctx, "outbox relay error", slog.Int("published", n), slog.Any("error", err))
			} else if n > 0 {
				r.log.DebugContext(ctx, "outbox relayed", slog.Int("count", n))
			}
		}
	}
}

// RelayOnce xử lý tối đa một batch; trả số message đã publish và được đánh dấu.
// Publish lỗi → dừng ở message đó (nó và các message sau được thử lại lượt sau).
func (r *Relay) RelayOnce(ctx context.Context) (int, error) {
	return r.store.ProcessPending(ctx, r.batch, r.publish)
}

// publish đẩy một message outbox ra eventbus.
func (r *Relay) publish(ctx context.Context, m Message) error {
	msg := eventbus.Message{Key: m.Key, Value: m.Value, Headers: m.Headers}
	if err := r.pub.Publish(ctx, m.Topic, msg); err != nil {
		return fmt.Errorf("outbox: publish id=%s topic=%s: %w", m.ID, m.Topic, err)
	}
	return nil
}
