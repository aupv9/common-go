package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/aupv9/common-go/transport/eventbus"
)

// fetchResult là một kết quả FetchMessage được lập trình sẵn.
type fetchResult struct {
	msg kafkago.Message
	err error
}

// fakeReader trả lần lượt script; hết script thì chặn tới khi ctx huỷ/Close.
type fakeReader struct {
	mu        sync.Mutex
	script    []fetchResult
	committed []int64
	closed    chan struct{}
	closeOnce sync.Once
}

func newFakeReader(script ...fetchResult) *fakeReader {
	return &fakeReader{script: script, closed: make(chan struct{})}
}

func (f *fakeReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	f.mu.Lock()
	if len(f.script) > 0 {
		r := f.script[0]
		f.script = f.script[1:]
		f.mu.Unlock()
		return r.msg, r.err
	}
	f.mu.Unlock()
	select {
	case <-ctx.Done():
		return kafkago.Message{}, ctx.Err()
	case <-f.closed:
		return kafkago.Message{}, io.EOF
	}
}

func (f *fakeReader) CommitMessages(_ context.Context, msgs ...kafkago.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range msgs {
		f.committed = append(f.committed, m.Offset)
	}
	return nil
}

func (f *fakeReader) Close() error {
	f.closeOnce.Do(func() { close(f.closed) })
	return nil
}

func (f *fakeReader) commits() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.committed...)
}

// eventLog ghi thứ tự sự kiện (handler/publish) an toàn goroutine.
type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(e string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

func (l *eventLog) list() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

// syncPublisher là Publisher an toàn goroutine; failFirst lần publish đầu trả lỗi.
type syncPublisher struct {
	mu        sync.Mutex
	failFirst int
	log       *eventLog
}

func (p *syncPublisher) Publish(_ context.Context, topic string, msg eventbus.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failFirst != 0 {
		if p.failFirst > 0 {
			p.failFirst--
		}
		return errors.New("broker unavailable")
	}
	p.log.add("publish:" + topic + ":" + string(msg.Key))
	return nil
}

func (p *syncPublisher) Close() error { return nil }

func msgAt(offset int64, key string) fetchResult {
	return fetchResult{msg: kafkago.Message{Offset: offset, Key: []byte(key), Value: []byte("v")}}
}

// newTestSubscriber tạo Subscriber dùng reader giả và publisher cho trước, với
// backoff ngắn để test nhanh.
func newTestSubscriber(cfg Config, r *fakeReader, pub eventbus.Publisher) *Subscriber {
	s := NewSubscriber(Config{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s.cfg = cfg
	s.pub = pub
	s.newReader = func(kafkago.ReaderConfig) messageReader { return r }
	s.errBackoffMin = time.Millisecond
	s.errBackoffMax = 5 * time.Millisecond
	return s
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func equalInts(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestConsumeSurvivesFetchErrors: lỗi fetch không làm dừng consumer (trước đây
// goroutine return và consumer chết im lặng).
func TestConsumeSurvivesFetchErrors(t *testing.T) {
	r := newFakeReader(
		fetchResult{err: errors.New("group coordinator not available")},
		fetchResult{err: errors.New("group coordinator not available")},
		msgAt(1, "a"),
	)
	events := &eventLog{}
	s := newTestSubscriber(Config{}, r, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = s.Subscribe(ctx, "orders", "g", func(_ context.Context, m eventbus.Message) error {
		events.add("handle:" + string(m.Key))
		return nil
	})

	waitUntil(t, "commit of offset 1", func() bool { return equalInts(r.commits(), []int64{1}) })
	if err := s.consumerHealth(); err != nil {
		t.Errorf("consumer unhealthy after recovering: %v", err)
	}
	cancel()
	_ = s.Close()
}

// TestHandlerPanicRoutesToDLQ: handler panic không làm sập process; message đi
// đường retry → DLQ rồi được commit, message sau vẫn được xử lý.
func TestHandlerPanicRoutesToDLQ(t *testing.T) {
	r := newFakeReader(msgAt(1, "boom"), msgAt(2, "ok"))
	events := &eventLog{}
	pub := &syncPublisher{log: events}
	s := newTestSubscriber(Config{RetryMax: 1, RetryBackoff: time.Millisecond, DLQEnabled: true, DLQSuffix: ".DLQ"}, r, pub)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = s.Subscribe(ctx, "orders", "g", func(_ context.Context, m eventbus.Message) error {
		if string(m.Key) == "boom" {
			panic("nil map write")
		}
		events.add("handle:" + string(m.Key))
		return nil
	})

	waitUntil(t, "both commits", func() bool { return equalInts(r.commits(), []int64{1, 2}) })
	got := events.list()
	if len(got) != 2 || got[0] != "publish:orders.DLQ:boom" || got[1] != "handle:ok" {
		t.Errorf("events = %v, want [publish:orders.DLQ:boom handle:ok]", got)
	}
	cancel()
	_ = s.Close()
}

// TestRouteFailureBlocksInsteadOfSkipping: đẩy DLQ lỗi → thử lại tới khi được,
// KHÔNG đọc tiếp message sau (trước đây message sau được commit và message lỗi
// bị mất).
func TestRouteFailureBlocksInsteadOfSkipping(t *testing.T) {
	r := newFakeReader(msgAt(1, "bad"), msgAt(2, "good"))
	events := &eventLog{}
	pub := &syncPublisher{failFirst: 3, log: events}
	s := newTestSubscriber(Config{RetryMax: 0, DLQEnabled: true, DLQSuffix: ".DLQ"}, r, pub)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = s.Subscribe(ctx, "orders", "g", func(_ context.Context, m eventbus.Message) error {
		events.add("handle:" + string(m.Key))
		if string(m.Key) == "bad" {
			return errors.New("invalid payload")
		}
		return nil
	})

	waitUntil(t, "both commits", func() bool { return equalInts(r.commits(), []int64{1, 2}) })
	got := events.list()
	want := []string{"handle:bad", "publish:orders.DLQ:bad", "handle:good"}
	if len(got) != len(want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("events = %v, want %v", got, want)
		}
	}
	cancel()
	_ = s.Close()
}

// TestRouteFailureOnShutdownDoesNotCommit: đang chờ đẩy DLQ mà shutdown thì không
// commit — message được giao lại sau khi restart.
func TestRouteFailureOnShutdownDoesNotCommit(t *testing.T) {
	r := newFakeReader(msgAt(1, "bad"))
	pub := &syncPublisher{failFirst: -1, log: &eventLog{}} // luôn lỗi
	s := newTestSubscriber(Config{DLQEnabled: true}, r, pub)

	ctx, cancel := context.WithCancel(context.Background())
	_ = s.Subscribe(ctx, "orders", "g", func(context.Context, eventbus.Message) error { return errors.New("fail") })

	waitUntil(t, "consumer to report failing", func() bool { return s.consumerHealth() != nil })
	cancel()
	_ = s.Close()
	if c := r.commits(); len(c) != 0 {
		t.Errorf("committed %v while DLQ publish never succeeded", c)
	}
}

func TestReaderStateHealth(t *testing.T) {
	st := &readerState{topic: "orders", group: "g"}
	now := time.Now()
	for i := 0; i < 2; i++ {
		st.failed(errors.New("boom"))
	}
	if err := st.unhealthy(now, 3, time.Minute); err != nil {
		t.Errorf("2 failures should still be healthy: %v", err)
	}
	st.failed(errors.New("boom"))
	if err := st.unhealthy(time.Now(), 3, time.Minute); err == nil {
		t.Error("3 consecutive failures should be unhealthy")
	}
	if err := st.unhealthy(time.Now().Add(2*time.Minute), 3, time.Minute); err != nil {
		t.Errorf("stale failures (idle topic after recovery) should be healthy: %v", err)
	}
	st.ok()
	if err := st.unhealthy(time.Now(), 3, time.Minute); err != nil {
		t.Errorf("healthy after success: %v", err)
	}
}

func TestCheckerBrokerReachability(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	closed, _ := net.Listen("tcp", "127.0.0.1:0")
	closedAddr := closed.Addr().String()
	_ = closed.Close()

	ctx := context.Background()
	if err := NewChecker(Config{Brokers: []string{closedAddr, lis.Addr().String()}}, nil).Check(ctx); err != nil {
		t.Errorf("one reachable broker should be healthy: %v", err)
	}
	if err := NewChecker(Config{Brokers: []string{closedAddr}}, nil).Check(ctx); err == nil {
		t.Error("unreachable broker should be unhealthy")
	}
	if err := NewChecker(Config{}, nil).Check(ctx); err == nil {
		t.Error("no brokers configured should be unhealthy")
	}

	// Broker tới được nhưng consumer đang lỗi liên tiếp → vẫn DOWN.
	sub := NewSubscriber(Config{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	st := &readerState{topic: "orders", group: "g"}
	for i := 0; i < defaultUnhealthyAfter; i++ {
		st.failed(errors.New("fetch failed"))
	}
	sub.states = []*readerState{st}
	if err := NewChecker(Config{Brokers: []string{lis.Addr().String()}}, sub).Check(ctx); err == nil {
		t.Error("failing consumer should make the checker unhealthy")
	}
}
