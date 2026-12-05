package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aupv9/common-go/transport/eventbus"
	"github.com/aupv9/common-go/transport/eventbus/outbox"
	"github.com/aupv9/common-go/transport/eventbus/outbox/outboxtest"
)

// stickyPublisher luôn trả errs[topic] (nếu có) cho topic đó.
type stickyPublisher struct {
	mu   sync.Mutex
	errs map[string]error
	sent []string
}

func (p *stickyPublisher) Publish(_ context.Context, topic string, _ eventbus.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.errs[topic]; err != nil {
		return err
	}
	p.sent = append(p.sent, topic)
	return nil
}

func (p *stickyPublisher) Close() error { return nil }

func saveTopics(s *outboxtest.MemoryStore, topics ...string) {
	for _, tp := range topics {
		s.Save(outbox.Record{Topic: tp, Value: []byte("v")})
	}
}

// TestRelayQuarantinesPermanentErrors: lỗi bọc eventbus.ErrPermanent (vd message
// quá lớn) → cách ly ngay và publish tiếp phần sau, không chặn cả hàng đợi.
func TestRelayQuarantinesPermanentErrors(t *testing.T) {
	store := outboxtest.NewMemoryStore()
	saveTopics(store, "t1", "too-big", "t3")
	pub := &stickyPublisher{errs: map[string]error{
		"too-big": fmt.Errorf("%w: message size too large", eventbus.ErrPermanent),
	}}

	n, err := outbox.NewRelay(store, pub, discardLog()).RelayOnce(context.Background())
	if n != 2 || err != nil {
		t.Fatalf("RelayOnce = %d, %v; want 2, nil", n, err)
	}
	q := store.Quarantined()
	if len(q) != 1 || q[0].Topic != "too-big" || q[0].Attempts != 1 || store.Pending() != 0 {
		t.Errorf("quarantined = %+v, pending = %d", q, store.Pending())
	}
}

// TestRelayTransientErrorsKeepOrder: lỗi tạm thời (broker sập) không cách ly mà
// dừng batch, giữ thứ tự; message được đếm số lần thử.
func TestRelayTransientErrorsKeepOrder(t *testing.T) {
	store := outboxtest.NewMemoryStore()
	saveTopics(store, "t1", "t2")
	pub := &stickyPublisher{errs: map[string]error{"t1": errors.New("broker unavailable")}}
	relay := outbox.NewRelay(store, pub, discardLog())

	for i := 0; i < 5; i++ {
		if n, err := relay.RelayOnce(context.Background()); n != 0 || err == nil {
			t.Fatalf("round %d: RelayOnce = %d, %v; want 0 and an error", i, n, err)
		}
	}
	if store.Pending() != 2 || len(store.Quarantined()) != 0 || len(pub.sent) != 0 {
		t.Errorf("pending = %d, quarantined = %d, sent = %v", store.Pending(), len(store.Quarantined()), pub.sent)
	}
}

func TestRelayMaxAttemptsQuarantinesTransientFailures(t *testing.T) {
	store := outboxtest.NewMemoryStore()
	saveTopics(store, "stuck", "next")
	pub := &stickyPublisher{errs: map[string]error{"stuck": errors.New("topic authorization failed")}}
	relay := outbox.NewRelay(store, pub, discardLog(), outbox.WithMaxAttempts(3))

	for i := 0; i < 2; i++ {
		if _, err := relay.RelayOnce(context.Background()); err == nil {
			t.Fatalf("attempt %d should fail", i+1)
		}
	}
	// Lần thứ 3 chạm ngưỡng → cách ly và publish tiếp "next".
	if n, err := relay.RelayOnce(context.Background()); n != 1 || err != nil {
		t.Fatalf("third RelayOnce = %d, %v; want 1, nil", n, err)
	}
	q := store.Quarantined()
	if len(q) != 1 || q[0].Topic != "stuck" || q[0].Attempts != 3 {
		t.Errorf("quarantined = %+v", q)
	}
}

// TestRelayDrainsBacklogWithoutWaiting: lượt đầy batch → chạy lượt tiếp ngay,
// backlog 35 message (batch 10) xả hết trong một chu kỳ thay vì 4 chu kỳ.
func TestRelayDrainsBacklogWithoutWaiting(t *testing.T) {
	store := outboxtest.NewMemoryStore()
	for i := 0; i < 35; i++ {
		saveTopics(store, "t"+strconv.Itoa(i))
	}
	relay := outbox.NewRelay(store, &stickyPublisher{}, discardLog(),
		outbox.WithBatchSize(10), outbox.WithInterval(300*time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go relay.Run(ctx)

	// Một chu kỳ (~300ms) là đủ; nếu mỗi chu kỳ chỉ một batch thì cần ~1.2s.
	deadline := time.Now().Add(900 * time.Millisecond)
	for store.Pending() > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("backlog not drained in one interval: %d pending", store.Pending())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRelayPurge(t *testing.T) {
	store := outboxtest.NewMemoryStore()
	saveTopics(store, "t1", "t2")
	pub := &stickyPublisher{}
	ctx := context.Background()

	// Mặc định giữ 7 ngày → message vừa publish không bị xoá.
	relay := outbox.NewRelay(store, pub, discardLog())
	if _, err := relay.RelayOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := relay.PurgeOnce(ctx); n != 0 || err != nil {
		t.Errorf("default retention PurgeOnce = %d, %v; want 0", n, err)
	}
	if n, _ := outbox.NewRelay(store, pub, discardLog(), outbox.WithRetention(0)).PurgeOnce(ctx); n != 0 {
		t.Errorf("retention disabled but purged %d", n)
	}
	time.Sleep(5 * time.Millisecond)
	if n, err := outbox.NewRelay(store, pub, discardLog(), outbox.WithRetention(time.Millisecond)).PurgeOnce(ctx); n != 2 || err != nil {
		t.Errorf("PurgeOnce = %d, %v; want 2", n, err)
	}
	if len(store.Published()) != 0 {
		t.Errorf("published left = %d", len(store.Published()))
	}
}
