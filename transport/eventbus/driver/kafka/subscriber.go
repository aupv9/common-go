package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"strconv"
	"sync"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/aupv9/common-go/logger"
	"github.com/aupv9/common-go/transport/eventbus"
)

// Mặc định cho vòng consume và health của Subscriber.
const (
	defaultErrBackoffMin = 100 * time.Millisecond
	defaultErrBackoffMax = 5 * time.Second
	// Reader bị coi là không khoẻ khi lỗi liên tiếp ít nhất unhealthyAfter lần và
	// lỗi gần nhất còn trong unhealthyWindow (topic rảnh sau sự cố tự hồi phục).
	defaultUnhealthyAfter  = 3
	defaultUnhealthyWindow = 30 * time.Second
)

// messageReader là phần của *kafkago.Reader mà vòng consume cần (tách ra để test
// không cần broker).
type messageReader interface {
	FetchMessage(ctx context.Context) (kafkago.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafkago.Message) error
	Close() error
}

// Subscriber implement eventbus.Subscriber trên kafka.Reader (consumer group),
// commit thủ công để đạt at-least-once: chỉ commit khi handler thành công hoặc
// message đã được chuyển sang retry-topic/DLQ.
type Subscriber struct {
	cfg    Config
	log    *slog.Logger
	tracer trace.Tracer
	// pub dùng để đẩy DLQ và/hoặc retry-topic; nil nếu không bật cái nào.
	pub eventbus.Publisher

	newReader func(kafkago.ReaderConfig) messageReader

	// Backoff khi fetch lỗi hoặc đẩy retry/DLQ lỗi, và ngưỡng health.
	errBackoffMin   time.Duration
	errBackoffMax   time.Duration
	unhealthyAfter  int
	unhealthyWindow time.Duration

	mu      sync.Mutex
	readers []messageReader
	states  []*readerState
	wg      sync.WaitGroup

	// done đóng khi Close: ngắt mọi lượt chờ (backoff, chờ tới hạn retry) để Close
	// không bị giữ lại dù ctx truyền vào Subscribe không bao giờ huỷ.
	done      chan struct{}
	closeOnce sync.Once
}

// Header dùng cho AsyncRetry.
const (
	// retryCountHeader đếm số lần đã retry.
	retryCountHeader = "x-retry-count"
	// retryNotBeforeHeader là thời điểm sớm nhất (Unix milli) message ở
	// retry-topic được xử lý lại.
	retryNotBeforeHeader = "x-retry-not-before"
)

// NewSubscriber tạo Subscriber. Tạo sẵn một Publisher khi cần DLQ hoặc AsyncRetry.
func NewSubscriber(cfg Config, log *slog.Logger) *Subscriber {
	var pub eventbus.Publisher
	if cfg.DLQEnabled || cfg.AsyncRetry {
		pub = NewPublisher(cfg)
	}
	return &Subscriber{
		cfg:             cfg,
		log:             log,
		tracer:          otel.Tracer(tracerName),
		pub:             pub,
		newReader:       func(c kafkago.ReaderConfig) messageReader { return kafkago.NewReader(c) },
		errBackoffMin:   defaultErrBackoffMin,
		errBackoffMax:   defaultErrBackoffMax,
		unhealthyAfter:  defaultUnhealthyAfter,
		unhealthyWindow: defaultUnhealthyWindow,
		done:            make(chan struct{}),
	}
}

// Subscribe mở Concurrency reader (mặc định 1) cho topic+group, mỗi reader chạy
// vòng nhận trong goroutine riêng. Nhiều reader trong cùng group → Kafka chia
// partition cho từng reader, xử lý song song nhưng giữ thứ tự trong mỗi partition.
func (s *Subscriber) Subscribe(ctx context.Context, topic, group string, h eventbus.Handler) error {
	n := s.cfg.Concurrency
	if n < 1 {
		n = 1
	}
	for i := 0; i < n; i++ {
		r := s.newReader(s.readerConfig(topic, group))
		st := &readerState{topic: topic, group: group}

		s.mu.Lock()
		s.readers = append(s.readers, r)
		s.states = append(s.states, st)
		s.mu.Unlock()

		s.wg.Add(1)
		go s.consume(ctx, r, st, topic, h)
	}
	return nil
}

// readerConfig dựng cấu hình reader: dialer mang TLS/SASL, commit interval, và
// đưa log lỗi nội bộ của kafka-go (mất kết nối, lỗi group...) ra slog — mặc định
// kafka-go không log gì nên các lỗi này trước đây vô hình.
func (s *Subscriber) readerConfig(topic, group string) kafkago.ReaderConfig {
	return kafkago.ReaderConfig{
		Brokers:          s.cfg.Brokers,
		GroupID:          group,
		Topic:            topic,
		Dialer:           s.cfg.dialer(),
		CommitInterval:   s.cfg.CommitInterval,
		ReadBatchTimeout: s.cfg.ReadTimeout,
		ErrorLogger: kafkago.LoggerFunc(func(msg string, args ...any) {
			s.log.Warn("kafka reader error",
				slog.String("topic", topic), slog.String("group", group),
				slog.String("detail", fmt.Sprintf(msg, args...)))
		}),
	}
}

// consume vòng lặp nhận message tới khi ctx huỷ hoặc reader đóng. Lỗi fetch khác
// được thử lại với backoff (reader của kafka-go vẫn dùng tiếp được) thay vì dừng
// goroutine — trước đây một lỗi fetch khiến consumer chết im lặng.
func (s *Subscriber) consume(ctx context.Context, r messageReader, st *readerState, topic string, h eventbus.Handler) {
	defer s.wg.Done()
	backoff := s.errBackoffMin
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			// ctx huỷ hoặc reader đã đóng → kết thúc êm.
			if ctx.Err() != nil || errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) {
				return
			}
			st.failed(err)
			s.log.ErrorContext(ctx, "kafka fetch error; retrying",
				slog.String("topic", topic), slog.Duration("backoff", backoff), slog.Any("error", err))
			if !s.sleep(ctx, backoff) {
				return
			}
			backoff = s.nextBackoff(backoff)
			continue
		}
		backoff = s.errBackoffMin
		st.ok()

		s.processMessage(ctx, r, st, topic, m, h)
	}
}

// processMessage xử lý một message: chờ tới hạn (message từ retry-topic),
// extract trace, retry handler, đẩy retry-topic/DLQ nếu fail, rồi commit. Tách
// hàm để defer span chạy đúng phạm vi từng message.
func (s *Subscriber) processMessage(ctx context.Context, r messageReader, st *readerState, topic string, m kafkago.Message, h eventbus.Handler) {
	ebMsg := eventbus.Message{
		Key:     m.Key,
		Value:   m.Value,
		Headers: fromKafkaHeaders(m.Headers),
	}

	// Message từ retry-topic chưa tới hạn → chờ. Việc chờ chặn partition của
	// retry-topic (không chặn topic gốc); message phía sau được đẩy sang sau nên
	// cũng tới hạn sau. Shutdown trong lúc chờ → không commit, giao lại sau.
	if d := s.retryWait(ebMsg, time.Now()); d > 0 && !s.sleep(ctx, d) {
		return
	}

	msgCtx := eventbus.ExtractTrace(ctx, ebMsg)
	msgCtx = logger.IntoContext(msgCtx, s.log)
	if s.cfg.Tracing {
		var span trace.Span
		msgCtx, span = s.tracer.Start(msgCtx, topic+" process", trace.WithSpanKind(trace.SpanKindConsumer))
		defer span.End()
	}

	// AsyncRetry: chạy handler MỘT lần (không sleep chặn partition); thất bại thì
	// đẩy retry-topic/DLQ. Mặc định: retry inline có backoff.
	var hErr error
	if s.cfg.AsyncRetry {
		hErr = s.callHandler(msgCtx, h, ebMsg)
	} else {
		hErr = s.handleWithRetry(msgCtx, ebMsg, h)
	}

	if hErr != nil {
		// Đang shutdown: KHÔNG route, KHÔNG commit → message được giao lại sau
		// restart/rebalance. Không route vì lỗi có thể chỉ do lượt retry bị ngắt
		// giữa chừng — đẩy DLQ lúc này là bỏ message khi chưa thử đủ.
		if s.stopped(ctx) || !s.routeUntilDone(ctx, msgCtx, st, topic, ebMsg) {
			return
		}
	}

	if err := r.CommitMessages(ctx, m); err != nil {
		s.log.ErrorContext(ctx, "kafka commit failed", slog.String("topic", topic), slog.Any("error", err))
	}
}

// routeUntilDone đẩy message lỗi sang retry-topic/DLQ, thử lại với backoff tới
// khi thành công. Không được bỏ qua để đọc message kế tiếp: commit offset của
// message sau sẽ vượt qua message này và làm mất nó. Trả false nếu ctx huỷ hoặc
// Close được gọi trước khi đẩy được.
func (s *Subscriber) routeUntilDone(ctx, msgCtx context.Context, st *readerState, topic string, msg eventbus.Message) bool {
	backoff := s.errBackoffMin
	for {
		err := s.routeFailed(msgCtx, topic, msg)
		if err == nil {
			return true
		}
		st.failed(err)
		s.log.ErrorContext(msgCtx, "kafka retry/DLQ publish failed; retrying (partition blocked)",
			slog.String("topic", topic), slog.Duration("backoff", backoff), slog.Any("error", err))
		if !s.sleep(ctx, backoff) {
			return false
		}
		backoff = s.nextBackoff(backoff)
	}
}

// routeFailed quyết định nơi đẩy message thất bại:
//   - AsyncRetry & chưa vượt RetryMax → retry-topic (tăng x-retry-count, đặt
//     x-retry-not-before = bây giờ + AsyncRetryDelay);
//   - ngược lại → DLQ (nếu bật), hoặc drop (log) nếu DLQ tắt.
//
// Trả lỗi nếu việc publish thất bại. Trả nil khi đã route xong hoặc chủ động drop.
func (s *Subscriber) routeFailed(ctx context.Context, topic string, msg eventbus.Message) error {
	if s.cfg.AsyncRetry {
		count := retryCount(msg)
		if count < s.cfg.RetryMax && s.pub != nil {
			next := msg
			next.Headers = cloneHeaders(msg.Headers)
			setRetryCount(&next, count+1)
			delay := s.cfg.asyncRetryDelay()
			next.Headers[retryNotBeforeHeader] = strconv.FormatInt(time.Now().Add(delay).UnixMilli(), 10)
			rt := s.cfg.retryTopic(topic)
			if err := s.pub.Publish(ctx, rt, next); err != nil {
				return err
			}
			s.log.WarnContext(ctx, "message sent to retry-topic",
				slog.String("topic", topic), slog.String("retry_topic", rt),
				slog.Int("attempt", count+1), slog.Duration("delay", delay))
			return nil
		}
		// vượt RetryMax → rơi xuống DLQ bên dưới.
	}

	if s.cfg.DLQEnabled && s.pub != nil {
		dlq := s.cfg.dlqTopic(topic)
		if err := s.pub.Publish(ctx, dlq, msg); err != nil {
			return err
		}
		s.log.WarnContext(ctx, "message routed to DLQ", slog.String("topic", topic), slog.String("dlq", dlq))
		return nil
	}

	s.log.ErrorContext(ctx, "message dropped after retries (DLQ disabled)", slog.String("topic", topic))
	return nil
}

// retryCount đọc header x-retry-count (0 nếu không có/không hợp lệ).
func retryCount(msg eventbus.Message) int {
	if msg.Headers == nil {
		return 0
	}
	n, _ := strconv.Atoi(msg.Headers[retryCountHeader])
	return n
}

// retryWait trả thời gian còn phải chờ trước khi xử lý msg theo header
// x-retry-not-before: 0 nếu không có header, header không hợp lệ, hoặc đã tới
// hạn. Chặn trên bởi AsyncRetryDelay để header sai (đồng hồ lệch giữa các pod,
// sai đơn vị) không giữ partition quá lâu.
func (s *Subscriber) retryWait(msg eventbus.Message, now time.Time) time.Duration {
	v, ok := msg.Headers[retryNotBeforeHeader]
	if !ok {
		return 0
	}
	ms, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0
	}
	d := time.UnixMilli(ms).Sub(now)
	if limit := s.cfg.asyncRetryDelay(); d > limit {
		d = limit
	}
	if d < 0 {
		return 0
	}
	return d
}

// setRetryCount ghi header x-retry-count.
func setRetryCount(msg *eventbus.Message, n int) {
	if msg.Headers == nil {
		msg.Headers = map[string]string{}
	}
	msg.Headers[retryCountHeader] = strconv.Itoa(n)
}

// cloneHeaders copy map header để không sửa message gốc.
func cloneHeaders(h map[string]string) map[string]string {
	out := make(map[string]string, len(h)+1)
	for k, v := range h {
		out[k] = v
	}
	return out
}

// handleWithRetry gọi handler, retry tối đa RetryMax lần với backoff. Tôn trọng
// ctx huỷ. Trả lỗi cuối cùng nếu vẫn fail.
func (s *Subscriber) handleWithRetry(ctx context.Context, msg eventbus.Message, h eventbus.Handler) error {
	var err error
	for attempt := 0; attempt <= s.cfg.RetryMax; attempt++ {
		if err = s.callHandler(ctx, h, msg); err == nil {
			return nil
		}
		if attempt == s.cfg.RetryMax {
			break
		}
		if !s.sleep(ctx, s.cfg.RetryBackoff) {
			return err
		}
	}
	return err
}

// callHandler gọi handler và biến panic thành lỗi (log kèm stack) để message đi
// đường retry/DLQ như mọi lỗi khác thay vì làm sập cả process.
func (s *Subscriber) callHandler(ctx context.Context, h eventbus.Handler, msg eventbus.Message) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			s.log.ErrorContext(ctx, "kafka handler panic",
				slog.Any("panic", rec), slog.String("stack", string(debug.Stack())))
			err = fmt.Errorf("kafka: handler panic: %v", rec)
		}
	}()
	return h(ctx, msg)
}

// nextBackoff nhân đôi backoff, chặn trên bởi errBackoffMax.
func (s *Subscriber) nextBackoff(d time.Duration) time.Duration {
	d *= 2
	if d > s.errBackoffMax {
		d = s.errBackoffMax
	}
	return d
}

// consumerHealth trả lỗi nếu có reader đang lỗi liên tiếp (fetch hoặc đẩy
// retry/DLQ); nil nếu mọi reader khoẻ.
func (s *Subscriber) consumerHealth() error {
	s.mu.Lock()
	states := append([]*readerState(nil), s.states...)
	s.mu.Unlock()

	now := time.Now()
	for _, st := range states {
		if err := st.unhealthy(now, s.unhealthyAfter, s.unhealthyWindow); err != nil {
			return err
		}
	}
	return nil
}

// Close dừng mọi reader, ngắt các lượt chờ, chờ goroutine kết thúc và đóng DLQ
// publisher. Handler đang chạy được chạy xong; message đang chờ tới hạn retry
// hoặc đang thử đẩy retry-topic/DLQ thì không commit (giao lại sau restart).
func (s *Subscriber) Close() error {
	s.closeOnce.Do(func() {
		if s.done != nil {
			close(s.done)
		}
	})
	s.mu.Lock()
	readers := s.readers
	s.readers = nil
	s.states = nil
	s.mu.Unlock()

	var firstErr error
	for _, r := range readers {
		if err := r.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	s.wg.Wait()
	if s.pub != nil {
		if err := s.pub.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// readerState theo dõi lỗi liên tiếp của một reader cho health check.
type readerState struct {
	topic, group string

	mu        sync.Mutex
	failures  int
	lastErr   error
	lastErrAt time.Time
}

func (st *readerState) failed(err error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.failures++
	st.lastErr = err
	st.lastErrAt = time.Now()
}

func (st *readerState) ok() {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.failures = 0
	st.lastErr = nil
}

// unhealthy: lỗi liên tiếp >= after và lỗi gần nhất còn trong window.
func (st *readerState) unhealthy(now time.Time, after int, window time.Duration) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.failures >= after && now.Sub(st.lastErrAt) < window {
		return fmt.Errorf("eventbus: consumer topic=%s group=%s failing (%d consecutive errors): %w",
			st.topic, st.group, st.failures, st.lastErr)
	}
	return nil
}

// stopped báo ctx đã huỷ hoặc Close đã được gọi.
func (s *Subscriber) stopped(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// sleep chờ d; trả false nếu ctx huỷ hoặc Close được gọi trước khi hết d.
func (s *Subscriber) sleep(ctx context.Context, d time.Duration) bool {
	if s.stopped(ctx) {
		return false
	}
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-s.done:
		return false
	case <-t.C:
		return true
	}
}
