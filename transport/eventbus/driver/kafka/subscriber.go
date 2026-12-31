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

const (
	defaultErrBackoffMin   = 100 * time.Millisecond
	defaultErrBackoffMax   = 5 * time.Second
	defaultUnhealthyAfter  = 3
	defaultUnhealthyWindow = 30 * time.Second
)

type messageReader interface {
	FetchMessage(ctx context.Context) (kafkago.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafkago.Message) error
	Close() error
}

type Subscriber struct {
	cfg    Config
	log    *slog.Logger
	tracer trace.Tracer
	pub    eventbus.Publisher

	newReader func(kafkago.ReaderConfig) messageReader

	errBackoffMin   time.Duration
	errBackoffMax   time.Duration
	unhealthyAfter  int
	unhealthyWindow time.Duration

	mu      sync.Mutex
	readers []messageReader
	states  []*readerState
	wg      sync.WaitGroup

	done      chan struct{}
	closeOnce sync.Once
}

const (
	retryCountHeader     = "x-retry-count"
	retryNotBeforeHeader = "x-retry-not-before"
)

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

func (s *Subscriber) consume(ctx context.Context, r messageReader, st *readerState, topic string, h eventbus.Handler) {
	defer s.wg.Done()
	backoff := s.errBackoffMin
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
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

func (s *Subscriber) processMessage(ctx context.Context, r messageReader, st *readerState, topic string, m kafkago.Message, h eventbus.Handler) {
	ebMsg := eventbus.Message{
		Key:     m.Key,
		Value:   m.Value,
		Headers: fromKafkaHeaders(m.Headers),
	}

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

	var hErr error
	if s.cfg.AsyncRetry {
		hErr = s.callHandler(msgCtx, h, ebMsg)
	} else {
		hErr = s.handleWithRetry(msgCtx, ebMsg, h)
	}

	if hErr != nil {
		if s.stopped(ctx) || !s.routeUntilDone(ctx, msgCtx, st, topic, ebMsg) {
			return
		}
	}

	if err := r.CommitMessages(ctx, m); err != nil {
		s.log.ErrorContext(ctx, "kafka commit failed", slog.String("topic", topic), slog.Any("error", err))
	}
}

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

func retryCount(msg eventbus.Message) int {
	if msg.Headers == nil {
		return 0
	}
	n, _ := strconv.Atoi(msg.Headers[retryCountHeader])
	return n
}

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

func setRetryCount(msg *eventbus.Message, n int) {
	if msg.Headers == nil {
		msg.Headers = map[string]string{}
	}
	msg.Headers[retryCountHeader] = strconv.Itoa(n)
}

func cloneHeaders(h map[string]string) map[string]string {
	out := make(map[string]string, len(h)+1)
	for k, v := range h {
		out[k] = v
	}
	return out
}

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

func (s *Subscriber) nextBackoff(d time.Duration) time.Duration {
	d *= 2
	if d > s.errBackoffMax {
		d = s.errBackoffMax
	}
	return d
}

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

func (st *readerState) unhealthy(now time.Time, after int, window time.Duration) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.failures >= after && now.Sub(st.lastErrAt) < window {
		return fmt.Errorf("eventbus: consumer topic=%s group=%s failing (%d consecutive errors): %w",
			st.topic, st.group, st.failures, st.lastErr)
	}
	return nil
}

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
