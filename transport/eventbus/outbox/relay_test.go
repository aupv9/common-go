package outbox_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/fx"

	"github.com/aupv9/common-go/transport/eventbus"
	"github.com/aupv9/common-go/transport/eventbus/outbox"
	"github.com/aupv9/common-go/transport/eventbus/outbox/outboxtest"
)

// fakePublisher ghi lại message đã publish; failOnce[topic] = lỗi trả về ở lần
// publish đầu tiên của topic đó.
type fakePublisher struct {
	mu       sync.Mutex
	sent     []string
	msgs     []eventbus.Message
	failOnce map[string]error
}

func (p *fakePublisher) Publish(_ context.Context, topic string, msg eventbus.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sent = append(p.sent, topic)
	if err, ok := p.failOnce[topic]; ok {
		delete(p.failOnce, topic)
		return err
	}
	p.msgs = append(p.msgs, msg)
	return nil
}

func (p *fakePublisher) Close() error { return nil }

func (p *fakePublisher) sentTopics() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return strings.Join(p.sent, ",")
}

func discardLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestRelayOncePublishesInOrder(t *testing.T) {
	store := outboxtest.NewMemoryStore()
	store.Save(outbox.Record{Topic: "t1", Key: []byte("k1"), Value: []byte("v1"), Headers: map[string]string{"h": "1"}})
	store.Save(outbox.Record{Topic: "t2", Value: []byte("v2")})
	store.Save(outbox.Record{Topic: "t3", Value: []byte("v3")})

	pub := &fakePublisher{}
	n, err := outbox.NewRelay(store, pub, discardLog()).RelayOnce(context.Background())
	if err != nil || n != 3 {
		t.Fatalf("RelayOnce = %d, %v; want 3, nil", n, err)
	}
	if got := pub.sentTopics(); got != "t1,t2,t3" {
		t.Errorf("published %q, want t1,t2,t3", got)
	}
	first := pub.msgs[0]
	if string(first.Key) != "k1" || string(first.Value) != "v1" || first.Headers["h"] != "1" {
		t.Errorf("first message = %+v", first)
	}
	if store.Pending() != 0 {
		t.Errorf("pending = %d, want 0", store.Pending())
	}
}

// TestRelayOnceStopsAtPublishFailure: publish lỗi → message trước đó đã được
// đánh dấu, message lỗi và phần sau được publish ở lượt kế tiếp.
func TestRelayOnceStopsAtPublishFailure(t *testing.T) {
	store := outboxtest.NewMemoryStore()
	store.Save(outbox.Record{Topic: "t1", Value: []byte("v")})
	failedID := store.Save(outbox.Record{Topic: "t2", Value: []byte("v")})
	store.Save(outbox.Record{Topic: "t3", Value: []byte("v")})

	errBroker := errors.New("broker down")
	pub := &fakePublisher{failOnce: map[string]error{"t2": errBroker}}
	relay := outbox.NewRelay(store, pub, discardLog())

	n, err := relay.RelayOnce(context.Background())
	if n != 1 || !errors.Is(err, errBroker) {
		t.Fatalf("RelayOnce = %d, %v; want 1, broker error", n, err)
	}
	if !strings.Contains(err.Error(), "id="+failedID) || !strings.Contains(err.Error(), "topic=t2") {
		t.Errorf("error %q should name the failed message", err)
	}
	if store.Pending() != 2 {
		t.Fatalf("pending = %d, want 2", store.Pending())
	}

	n, err = relay.RelayOnce(context.Background())
	if n != 2 || err != nil {
		t.Fatalf("retry RelayOnce = %d, %v; want 2, nil", n, err)
	}
	if got := pub.sentTopics(); got != "t1,t2,t2,t3" {
		t.Errorf("publish attempts %q, want t1,t2,t2,t3", got)
	}
}

// TestRelayZeroOptionsKeepDefaults: WithInterval(0)/WithBatchSize(0) không làm
// Run panic (time.NewTicker(0)) hay xử lý 0 message mỗi vòng.
func TestRelayZeroOptionsKeepDefaults(t *testing.T) {
	store := outboxtest.NewMemoryStore()
	store.Save(outbox.Record{Topic: "t1", Value: []byte("v")})
	relay := outbox.NewRelay(store, &fakePublisher{}, discardLog(), outbox.WithBatchSize(0), outbox.WithInterval(0))

	if n, err := relay.RelayOnce(context.Background()); n != 1 || err != nil {
		t.Fatalf("RelayOnce = %d, %v; want 1, nil", n, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); relay.Run(ctx) }()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}
}

// TestModuleRunsRelayAndStopsOnShutdown: outbox.Module chỉ cần một outbox.Store
// trong graph (không phụ thuộc DB), chạy relay nền và dừng hẳn khi app Stop.
func TestModuleRunsRelayAndStopsOnShutdown(t *testing.T) {
	store := outboxtest.NewMemoryStore()
	pub := &fakePublisher{}
	app := fx.New(
		fx.Provide(
			func() outbox.Store { return store },
			func() eventbus.Publisher { return pub },
			discardLog,
		),
		outbox.Module(outbox.WithInterval(10*time.Millisecond)),
		fx.NopLogger,
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := app.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	store.Save(outbox.Record{Topic: "t1", Value: []byte("v")})
	waitFor(t, func() bool { return store.Pending() == 0 })

	if err := app.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	// Relay đã dừng: message ghi sau Stop không được publish.
	store.Save(outbox.Record{Topic: "after-stop", Value: []byte("v")})
	time.Sleep(50 * time.Millisecond)
	if store.Pending() != 1 || strings.Contains(pub.sentTopics(), "after-stop") {
		t.Errorf("relay still running after Stop (published %q)", pub.sentTopics())
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 2s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
