package kafka

import (
	"context"
	"errors"
	"fmt"
)

// Checker là health.Checker cho eventbus (readiness). DOWN khi:
//   - một consumer đang lỗi liên tiếp (fetch lỗi, hoặc không đẩy được message lỗi
//     sang retry-topic/DLQ), hoặc
//   - không mở được kết nối tới broker nào. Kết nối dùng đúng TLS/SASL đã cấu
//     hình nên sai chứng chỉ hay sai mật khẩu cũng lộ ra ở đây.
type Checker struct {
	cfg Config
	sub *Subscriber
}

// NewChecker tạo Checker; sub có thể nil (chỉ kiểm kết nối broker).
func NewChecker(cfg Config, sub *Subscriber) *Checker {
	return &Checker{cfg: cfg, sub: sub}
}

// Name định danh checker trong /readyz.
func (c *Checker) Name() string { return "eventbus" }

// Check trả nil nếu consumer khoẻ và dial được ít nhất một broker trong hạn ctx.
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
