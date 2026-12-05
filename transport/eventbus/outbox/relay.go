package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/aupv9/common-go/transport/eventbus"
)

// Giá trị mặc định của Relay.
const (
	defaultBatchSize = 100
	defaultInterval  = time.Second
	// defaultRetention: giữ message đã publish 7 ngày (để truy vết) rồi xoá.
	defaultRetention = 7 * 24 * time.Hour
	// purgeEvery là khoảng tối thiểu giữa hai lượt dọn; purgeBatch là số row xoá
	// mỗi câu lệnh (xoá theo lô để không giữ khoá lâu).
	purgeEvery = time.Minute
	purgeBatch = 1000
)

// Relay định kỳ lấy message chưa publish từ Store và publish ra eventbus. Logic
// khoá/đánh dấu nằm trong Store; Relay lo vòng lặp, publish, quyết định cách ly
// và dọn kho nên dùng chung được cho mọi DB.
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

// Option tinh chỉnh Relay.
type Option func(*Relay)

// WithBatchSize đặt số message xử lý mỗi lượt (mặc định 100; <= 0 giữ mặc định).
func WithBatchSize(n int) Option { return func(r *Relay) { r.batch = n } }

// WithInterval đặt chu kỳ poll (mặc định 1s; <= 0 giữ mặc định). Khi một lượt xử
// lý đầy batch, Relay chạy lượt kế tiếp ngay để xả backlog thay vì chờ chu kỳ.
func WithInterval(d time.Duration) Option { return func(r *Relay) { r.interval = d } }

// WithMaxAttempts cách ly message sau n lần publish thất bại vì lỗi tạm thời
// (mặc định 0 = không giới hạn: lỗi tạm thời dừng batch và thử lại mãi để giữ
// thứ tự). Lỗi bọc eventbus.ErrPermanent luôn cách ly ngay, bất kể n. Lưu ý: khi
// broker sập lâu, message ở đầu hàng đợi sẽ bị cách ly sau n lượt.
func WithMaxAttempts(n int) Option { return func(r *Relay) { r.maxAttempts = n } }

// WithRetention đặt thời gian giữ message ĐÃ publish trước khi xoá (mặc định 7
// ngày; <= 0 = không xoá). Chỉ có tác dụng khi Store implement Purger. Message
// chưa publish hoặc đã cách ly không bao giờ bị xoá.
func WithRetention(d time.Duration) Option { return func(r *Relay) { r.retention = d } }

// NewRelay tạo Relay đọc từ store và publish qua pub.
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

// Run lặp poll tới khi ctx huỷ.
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

// drain chạy RelayOnce liên tiếp khi mỗi lượt đều đầy batch (còn backlog), dừng
// khi hết backlog, gặp lỗi hoặc ctx huỷ.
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

// RelayOnce xử lý tối đa một batch; trả số message đã publish và được đánh dấu.
// Publish lỗi tạm thời → dừng ở message đó (nó và các message sau được thử lại
// lượt sau); lỗi vĩnh viễn → message bị cách ly và batch chạy tiếp.
func (r *Relay) RelayOnce(ctx context.Context) (int, error) {
	return r.store.ProcessPending(ctx, r.batch, r.publish)
}

// publish đẩy một message outbox ra eventbus và quyết định cách ly khi lỗi.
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

// maybePurge dọn kho nếu bật retention, Store hỗ trợ và đã qua purgeEvery.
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

// PurgeOnce xoá (theo lô) các message đã publish cũ hơn retention; trả tổng số đã
// xoá. Trả (0, nil) nếu retention tắt hoặc Store không implement Purger.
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
