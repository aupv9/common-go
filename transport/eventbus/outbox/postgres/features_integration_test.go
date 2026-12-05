//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/aupv9/common-go/config"
	"github.com/aupv9/common-go/transport/eventbus/driver/kafka"
	"github.com/aupv9/common-go/transport/eventbus/outbox"
	"github.com/aupv9/common-go/transport/eventbus/outbox/postgres"
)

func recs(topics ...string) []outbox.Record {
	out := make([]outbox.Record, len(topics))
	for i, tp := range topics {
		out[i] = outbox.Record{Topic: tp, Value: []byte("v")}
	}
	return out
}

// TestOrderingLockSerializesRelays: mặc định chỉ một relay chạy tại một thời
// điểm (relay khác nhận 0 message) để message cùng key không ra sai thứ tự khi có
// nhiều replica; WithConcurrentRelays bỏ khoá này.
func TestOrderingLockSerializesRelays(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	saveCommitted(t, pool, recs("t1", "t2", "t3", "t4")...)

	inHandle, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	done := make(chan int, 1)
	go func() {
		n, err := postgres.NewStore(pool).ProcessPending(ctx, 2, func(context.Context, outbox.Message) error {
			once.Do(func() { close(inHandle) })
			<-release
			return nil
		})
		if err != nil {
			t.Errorf("first relay: %v", err)
		}
		done <- n
	}()
	<-inHandle

	n, err := postgres.NewStore(pool).ProcessPending(ctx, 10, func(context.Context, outbox.Message) error {
		t.Error("handle called while another relay holds the ordering lock")
		return nil
	})
	if n != 0 || err != nil {
		t.Errorf("second ordered relay = %d, %v; want 0, nil", n, err)
	}

	var got []string
	n, err = postgres.NewStore(pool, postgres.WithConcurrentRelays()).ProcessPending(ctx, 10, func(_ context.Context, m outbox.Message) error {
		got = append(got, m.Topic)
		return nil
	})
	if err != nil || n != 2 || strings.Join(got, ",") != "t3,t4" {
		t.Errorf("concurrent relay delivered %v (n=%d, err=%v); want t3,t4", got, n, err)
	}

	close(release)
	if n := <-done; n != 2 {
		t.Errorf("first relay published %d, want 2", n)
	}
}

func TestQuarantineAndRequeue(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	store := postgres.NewStore(pool)
	saveCommitted(t, pool, recs("big")...)

	n, err := store.ProcessPending(ctx, 10, func(context.Context, outbox.Message) error {
		return outbox.Quarantine(errors.New("message size too large"))
	})
	if n != 0 || err != nil {
		t.Fatalf("quarantine run = %d, %v; want 0, nil", n, err)
	}
	var (
		attempts int
		lastErr  string
		failed   bool
	)
	if err := pool.QueryRow(ctx, `SELECT attempts, last_error, failed_at IS NOT NULL FROM outbox_messages`).Scan(&attempts, &lastErr, &failed); err != nil {
		t.Fatalf("query: %v", err)
	}
	if attempts != 1 || !failed || !strings.Contains(lastErr, "message size too large") {
		t.Errorf("row attempts=%d failed=%v last_error=%q", attempts, failed, lastErr)
	}

	if n, err := store.Requeue(ctx, "1"); n != 1 || err != nil {
		t.Fatalf("Requeue = %d, %v; want 1", n, err)
	}
	var seen []outbox.Message
	n, err = store.ProcessPending(ctx, 10, func(_ context.Context, m outbox.Message) error {
		seen = append(seen, m)
		return nil
	})
	if err != nil || n != 1 || seen[0].Attempts != 0 {
		t.Fatalf("after requeue delivered %+v (n=%d, err=%v); want big with Attempts=0", seen, n, err)
	}
	if n, _ := store.Requeue(ctx, "1"); n != 0 {
		t.Errorf("Requeue of a published message = %d, want 0", n)
	}
	if _, err := store.Requeue(ctx, "not-a-number"); err == nil {
		t.Error("Requeue with an invalid id should fail")
	}
}

// TestSchemaUpgradesExistingTable: bảng tạo bằng schema cũ được nâng cấp tại chỗ
// (thêm cột, thay index) mà không mất message đang chờ; chạy lại Schema an toàn.
func TestSchemaUpgradesExistingTable(t *testing.T) {
	pool := newEmptyPool(t)
	ctx := context.Background()
	const oldSchema = `
CREATE TABLE outbox_messages (
    id           BIGSERIAL PRIMARY KEY,
    topic        TEXT        NOT NULL,
    msg_key      BYTEA,
    payload      BYTEA       NOT NULL,
    headers      JSONB       NOT NULL DEFAULT '{}',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox_messages (id) WHERE published_at IS NULL;
INSERT INTO outbox_messages (topic, payload) VALUES ('legacy', 'v');`
	if _, err := pool.Exec(ctx, oldSchema); err != nil {
		t.Fatalf("old schema: %v", err)
	}
	for i := 0; i < 2; i++ {
		if _, err := pool.Exec(ctx, postgres.Schema); err != nil {
			t.Fatalf("upgrade run %d: %v", i+1, err)
		}
	}

	var oldIdx, newIdx int
	if err := pool.QueryRow(ctx, `SELECT
	        count(*) FILTER (WHERE indexname = 'idx_outbox_unpublished'),
	        count(*) FILTER (WHERE indexname = 'idx_outbox_pending')
	      FROM pg_indexes WHERE schemaname = current_schema()`).Scan(&oldIdx, &newIdx); err != nil {
		t.Fatalf("indexes: %v", err)
	}
	if oldIdx != 0 || newIdx != 1 {
		t.Errorf("old index count = %d, new index count = %d; want 0, 1", oldIdx, newIdx)
	}

	var seen []string
	n, err := postgres.NewStore(pool).ProcessPending(ctx, 10, func(_ context.Context, m outbox.Message) error {
		seen = append(seen, m.Topic)
		return nil
	})
	if err != nil || n != 1 || seen[0] != "legacy" {
		t.Fatalf("legacy row after upgrade: delivered %v (n=%d, err=%v)", seen, n, err)
	}
}

// TestOversizedMessageIsQuarantinedEndToEnd (Postgres + Kafka thật): message quá
// giới hạn kích thước ở giữa hàng đợi bị cách ly, các message trước/sau vẫn tới
// Kafka — trước đây nó chặn cả outbox mãi mãi.
func TestOversizedMessageIsQuarantinedEndToEnd(t *testing.T) {
	brokers := config.SplitList([]string{os.Getenv("TEST_KAFKA_BROKERS")})
	if len(brokers) == 0 {
		t.Skip("TEST_KAFKA_BROKERS not set")
	}
	pool := newTestPool(t)
	ctx := context.Background()
	topic := fmt.Sprintf("outbox-e2e-%d", time.Now().UnixNano())
	createKafkaTopic(t, brokers[0], topic)

	saveCommitted(t, pool,
		outbox.Record{Topic: topic, Key: []byte("before"), Value: []byte("v")},
		outbox.Record{Topic: topic, Key: []byte("huge"), Value: make([]byte, 2<<20)}, // 2 MiB > giới hạn 1 MiB
		outbox.Record{Topic: topic, Key: []byte("after"), Value: []byte("v")},
	)

	pub := kafka.NewPublisher(kafka.Config{Brokers: brokers})
	defer pub.Close()
	relay := outbox.NewRelay(postgres.NewStore(pool), pub, slog.New(slog.NewTextHandler(io.Discard, nil)))
	n, err := relay.RelayOnce(ctx)
	if n != 2 || err != nil {
		t.Fatalf("RelayOnce = %d, %v; want 2 published, oversized quarantined", n, err)
	}

	var key, lastErr string
	if err := pool.QueryRow(ctx,
		`SELECT convert_from(msg_key, 'UTF8'), last_error FROM outbox_messages WHERE failed_at IS NOT NULL`).Scan(&key, &lastErr); err != nil {
		t.Fatalf("quarantined row: %v", err)
	}
	if key != "huge" || !strings.Contains(lastErr, "permanent") {
		t.Errorf("quarantined key=%q last_error=%q", key, lastErr)
	}

	r := kafkago.NewReader(kafkago.ReaderConfig{Brokers: brokers, Topic: topic, Partition: 0, MaxWait: 500 * time.Millisecond})
	defer r.Close()
	rctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var got []string
	for len(got) < 2 {
		m, err := r.ReadMessage(rctx)
		if err != nil {
			t.Fatalf("read kafka (got %v): %v", got, err)
		}
		got = append(got, string(m.Key))
	}
	if strings.Join(got, ",") != "before,after" {
		t.Errorf("kafka received %v, want [before after]", got)
	}
}

// createKafkaTopic tạo topic 1 partition qua controller.
func createKafkaTopic(t *testing.T, broker, topic string) {
	t.Helper()
	conn, err := kafkago.Dial("tcp", broker)
	if err != nil {
		t.Fatalf("kafka dial: %v", err)
	}
	defer conn.Close()
	ctrl, err := conn.Controller()
	if err != nil {
		t.Fatalf("kafka controller: %v", err)
	}
	cc, err := kafkago.Dial("tcp", net.JoinHostPort(ctrl.Host, strconv.Itoa(ctrl.Port)))
	if err != nil {
		t.Fatalf("kafka dial controller: %v", err)
	}
	defer cc.Close()
	if err := cc.CreateTopics(kafkago.TopicConfig{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatalf("create topic: %v", err)
	}
}
