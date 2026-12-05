package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/aupv9/common-go/transport/eventbus"
)

// loopback là "broker" trong bộ nhớ: Publish đẩy message vào kênh của topic,
// reader của topic đó đọc ra — đủ để chạy trọn vòng topic → retry-topic → DLQ.
type loopback struct {
	mu     sync.Mutex
	topics map[string]chan kafkago.Message
	log    *eventLog
}

func newLoopback() *loopback {
	return &loopback{topics: map[string]chan kafkago.Message{}, log: &eventLog{}}
}

func (l *loopback) topic(name string) chan kafkago.Message {
	l.mu.Lock()
	defer l.mu.Unlock()
	ch, ok := l.topics[name]
	if !ok {
		ch = make(chan kafkago.Message, 16)
		l.topics[name] = ch
	}
	return ch
}

func (l *loopback) Publish(_ context.Context, topic string, msg eventbus.Message) error {
	l.log.add("publish:" + topic)
	l.topic(topic) <- kafkago.Message{Topic: topic, Key: msg.Key, Value: msg.Value, Headers: toKafkaHeaders(msg.Headers)}
	return nil
}

func (l *loopback) Close() error { return nil }

// chanReader đọc message từ một kênh của loopback.
type chanReader struct {
	ch     chan kafkago.Message
	closed chan struct{}
	once   sync.Once
}

func (r *chanReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	select {
	case m := <-r.ch:
		return m, nil
	case <-ctx.Done():
		return kafkago.Message{}, ctx.Err()
	case <-r.closed:
		return kafkago.Message{}, io.EOF
	}
}

func (r *chanReader) CommitMessages(context.Context, ...kafkago.Message) error { return nil }

func (r *chanReader) Close() error {
	r.once.Do(func() { close(r.closed) })
	return nil
}

// closeWithin gọi Close và fail nếu Close không trả về trong d.
func closeWithin(t *testing.T, s *Subscriber, d time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		_ = s.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("Close did not return within %v", d)
	}
}

// TestAsyncRetryIsDelayed: chạy trọn vòng topic → retry-topic → DLQ với handler
// luôn lỗi. Mỗi lần xử lý lại phải cách lần trước ít nhất AsyncRetryDelay —
// trước đây retry-topic được đọc lại ngay nên RetryMax lần thử cháy hết trong
// vài mili giây (vòng lặp nóng) và message vào DLQ trước khi sự cố kịp qua.
func TestAsyncRetryIsDelayed(t *testing.T) {
	const delay = 150 * time.Millisecond
	lb := newLoopback()
	s := NewSubscriber(Config{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s.cfg = Config{AsyncRetry: true, RetryMax: 2, AsyncRetryDelay: delay, DLQEnabled: true}
	s.pub = lb
	s.newReader = func(c kafkago.ReaderConfig) messageReader {
		return &chanReader{ch: lb.topic(c.Topic), closed: make(chan struct{})}
	}

	var mu sync.Mutex
	var calls []time.Time
	h := func(context.Context, eventbus.Message) error {
		mu.Lock()
		calls = append(calls, time.Now())
		mu.Unlock()
		return errors.New("downstream unavailable")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = s.Subscribe(ctx, "orders", "g", h)
	_ = s.Subscribe(ctx, "orders.retry", "g", h)

	if err := lb.Publish(ctx, "orders", eventbus.Message{Key: []byte("o-1")}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "message to reach the DLQ", func() bool {
		for _, e := range lb.log.list() {
			if e == "publish:orders.retry.DLQ" {
				return true
			}
		}
		return false
	})
	closeWithin(t, s, 2*time.Second)

	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 3 {
		t.Fatalf("handler called %d times, want 3 (1 + RetryMax 2)", len(calls))
	}
	// UnixMilli làm tròn xuống tới 1ms → chừa sai số nhỏ.
	for i := 1; i < len(calls); i++ {
		if gap := calls[i].Sub(calls[i-1]); gap < delay-5*time.Millisecond {
			t.Errorf("retry %d ran %v after the previous attempt, want >= %v", i, gap, delay)
		}
	}
}

// TestRouteFailedSetsRetryNotBefore: message đẩy sang retry-topic mang hạn xử lý
// lại = bây giờ + AsyncRetryDelay.
func TestRouteFailedSetsRetryNotBefore(t *testing.T) {
	pub := &fakePublisher{}
	s := newSubForTest(Config{AsyncRetry: true, RetryMax: 3, AsyncRetryDelay: 10 * time.Second}, pub)
	before := time.Now()
	if err := s.routeFailed(context.Background(), "orders", eventbus.Message{}); err != nil {
		t.Fatal(err)
	}
	ms, err := strconv.ParseInt(pub.published[0].msg.Headers[retryNotBeforeHeader], 10, 64)
	if err != nil {
		t.Fatalf("not-before header: %v", err)
	}
	due := time.UnixMilli(ms)
	if due.Before(before.Add(10*time.Second-time.Millisecond)) || due.After(time.Now().Add(10*time.Second)) {
		t.Errorf("not-before = %v, want ~now+10s", due)
	}
}

func TestRetryWait(t *testing.T) {
	now := time.Now()
	s := newSubForTest(Config{AsyncRetryDelay: 5 * time.Second}, nil)
	at := func(d time.Duration) eventbus.Message {
		return eventbus.Message{Headers: map[string]string{retryNotBeforeHeader: strconv.FormatInt(now.Add(d).UnixMilli(), 10)}}
	}
	cases := []struct {
		name string
		msg  eventbus.Message
		want time.Duration
	}{
		{"no header", eventbus.Message{}, 0},
		{"invalid header", eventbus.Message{Headers: map[string]string{retryNotBeforeHeader: "soon"}}, 0},
		{"already due", at(-time.Second), 0},
		{"due in 2s", at(2 * time.Second), 2 * time.Second},
		{"far future is capped at AsyncRetryDelay", at(time.Hour), 5 * time.Second},
	}
	for _, tc := range cases {
		got := s.retryWait(tc.msg, now)
		if diff := got - tc.want; diff < -time.Millisecond || diff > time.Millisecond {
			t.Errorf("%s: retryWait = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestCloseInterruptsRetryWait: Close không bị giữ lại bởi message đang chờ tới
// hạn retry (kể cả khi ctx của Subscribe không bao giờ huỷ); message đó không
// được xử lý và không commit — giao lại sau restart.
func TestCloseInterruptsRetryWait(t *testing.T) {
	m := msgAt(1, "o-1")
	m.msg.Headers = toKafkaHeaders(map[string]string{retryNotBeforeHeader: strconv.FormatInt(time.Now().Add(time.Hour).UnixMilli(), 10)})
	r := newFakeReader(m)
	s := newTestSubscriber(Config{AsyncRetry: true, AsyncRetryDelay: time.Hour}, r, &fakePublisher{})

	var called atomic.Bool
	_ = s.Subscribe(context.Background(), "orders.retry", "g", func(context.Context, eventbus.Message) error {
		called.Store(true)
		return nil
	})
	waitUntil(t, "message to be fetched", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.script) == 0
	})
	closeWithin(t, s, 2*time.Second)
	if called.Load() {
		t.Error("handler ran before the retry was due")
	}
	if c := r.commits(); len(c) != 0 {
		t.Errorf("committed %v for a message that was never processed", c)
	}
}

// TestCloseStopsRouteRetry: đẩy DLQ lỗi mãi mà Close được gọi (ctx không huỷ) →
// Close vẫn trả về, message không commit. Trước đây Close treo vô hạn.
func TestCloseStopsRouteRetry(t *testing.T) {
	r := newFakeReader(msgAt(1, "bad"))
	pub := &syncPublisher{failFirst: -1, log: &eventLog{}} // luôn lỗi
	s := newTestSubscriber(Config{DLQEnabled: true}, r, pub)
	_ = s.Subscribe(context.Background(), "orders", "g", func(context.Context, eventbus.Message) error { return errors.New("fail") })

	waitUntil(t, "consumer to report failing", func() bool { return s.consumerHealth() != nil })
	closeWithin(t, s, 2*time.Second)
	if c := r.commits(); len(c) != 0 {
		t.Errorf("committed %v while DLQ publish never succeeded", c)
	}
}

// TestCloseDuringInlineRetryDoesNotRoute: shutdown giữa các lần retry inline →
// không đẩy DLQ (message chưa được thử đủ), không commit.
func TestCloseDuringInlineRetryDoesNotRoute(t *testing.T) {
	r := newFakeReader(msgAt(1, "o-1"))
	pub := &syncPublisher{log: &eventLog{}}
	s := newTestSubscriber(Config{RetryMax: 3, RetryBackoff: time.Hour, DLQEnabled: true}, r, pub)

	first := make(chan struct{})
	var once sync.Once
	_ = s.Subscribe(context.Background(), "orders", "g", func(context.Context, eventbus.Message) error {
		once.Do(func() { close(first) })
		return errors.New("fail")
	})
	<-first
	closeWithin(t, s, 2*time.Second)
	if got := pub.log.list(); len(got) != 0 {
		t.Errorf("published %v on shutdown, want nothing (message not retried fully)", got)
	}
	if c := r.commits(); len(c) != 0 {
		t.Errorf("committed %v on shutdown", c)
	}
}
