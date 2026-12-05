//go:build integration

// Integration test cho driver Kafka — chạy với broker thật.
//
//	docker run -d --rm -p 9092:9092 apache/kafka:3.9.0
//	TEST_KAFKA_BROKERS="localhost:9092" go test -tags integration ./transport/eventbus/driver/kafka/...
package kafka_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/aupv9/common-go/config"
	"github.com/aupv9/common-go/transport/eventbus"
	"github.com/aupv9/common-go/transport/eventbus/driver/kafka"
)

func testBrokers(t *testing.T) []string {
	t.Helper()
	brokers := config.SplitList([]string{os.Getenv("TEST_KAFKA_BROKERS")})
	if len(brokers) == 0 {
		t.Skip("TEST_KAFKA_BROKERS not set")
	}
	return brokers
}

// createTopics tạo topic (1 partition) qua controller; topic trùng tên được bỏ qua.
func createTopics(t *testing.T, broker string, topics ...string) {
	t.Helper()
	conn, err := kafkago.Dial("tcp", broker)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	ctrl, err := conn.Controller()
	if err != nil {
		t.Fatalf("controller: %v", err)
	}
	cc, err := kafkago.Dial("tcp", net.JoinHostPort(ctrl.Host, strconv.Itoa(ctrl.Port)))
	if err != nil {
		t.Fatalf("dial controller: %v", err)
	}
	defer cc.Close()
	cfgs := make([]kafkago.TopicConfig, len(topics))
	for i, tp := range topics {
		cfgs[i] = kafkago.TopicConfig{Topic: tp, NumPartitions: 1, ReplicationFactor: 1}
	}
	if err := cc.CreateTopics(cfgs...); err != nil {
		t.Fatalf("create topics: %v", err)
	}
}

func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

func discardLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// TestPublishLatency: Publish đồng bộ không còn chờ ~1s gom batch (BatchTimeout
// mặc định của kafka-go). 20 lần publish tuần tự trước đây mất ~20s.
func TestPublishLatency(t *testing.T) {
	brokers := testBrokers(t)
	topic := uniqueName("latency")
	createTopics(t, brokers[0], topic)

	pub := kafka.NewPublisher(kafka.Config{Brokers: brokers})
	defer pub.Close()
	ctx := context.Background()
	if err := pub.Publish(ctx, topic, eventbus.Message{Value: []byte("warmup")}); err != nil {
		t.Fatalf("warmup publish: %v", err)
	}

	const n = 20
	start := time.Now()
	for i := 0; i < n; i++ {
		if err := pub.Publish(ctx, topic, eventbus.Message{Key: []byte(strconv.Itoa(i)), Value: []byte("v")}); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	elapsed := time.Since(start)
	t.Logf("%d sequential publishes in %v (avg %v)", n, elapsed, elapsed/n)
	if elapsed > 3*time.Second {
		t.Errorf("%d publishes took %v; BatchTimeout fix not effective", n, elapsed)
	}
}

// TestConsumerPanicGoesToDLQ: handler panic không làm sập process; message đi
// DLQ, message trước/sau vẫn được xử lý.
func TestConsumerPanicGoesToDLQ(t *testing.T) {
	brokers := testBrokers(t)
	topic := uniqueName("orders")
	createTopics(t, brokers[0], topic, topic+".DLQ")

	cfg := kafka.Config{
		Brokers:      brokers,
		RetryMax:     1,
		RetryBackoff: 10 * time.Millisecond,
		DLQEnabled:   true,
		DLQSuffix:    ".DLQ",
	}
	sub := kafka.NewSubscriber(cfg, discardLog())
	defer sub.Close()

	var mu sync.Mutex
	handled := map[string]bool{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sub.Subscribe(ctx, topic, uniqueName("group"), func(_ context.Context, m eventbus.Message) error {
		if string(m.Key) == "boom" {
			panic("handler bug")
		}
		mu.Lock()
		handled[string(m.Key)] = true
		mu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	pub := kafka.NewPublisher(cfg)
	defer pub.Close()
	for _, k := range []string{"ok-1", "boom", "ok-2"} {
		if err := pub.Publish(ctx, topic, eventbus.Message{Key: []byte(k), Value: []byte("v")}); err != nil {
			t.Fatalf("publish %s: %v", k, err)
		}
	}

	deadline := time.Now().Add(45 * time.Second)
	for {
		mu.Lock()
		done := handled["ok-1"] && handled["ok-2"]
		mu.Unlock()
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("handled = %v; consumer did not process ok-1/ok-2", handled)
		}
		time.Sleep(50 * time.Millisecond)
	}

	dlq := kafkago.NewReader(kafkago.ReaderConfig{Brokers: brokers, Topic: topic + ".DLQ", Partition: 0, MaxWait: 500 * time.Millisecond})
	defer dlq.Close()
	rctx, rcancel := context.WithTimeout(ctx, 20*time.Second)
	defer rcancel()
	m, err := dlq.ReadMessage(rctx)
	if err != nil {
		t.Fatalf("read DLQ: %v", err)
	}
	if string(m.Key) != "boom" {
		t.Errorf("DLQ message key = %q, want boom", m.Key)
	}
}

// TestAsyncRetryWaitsBetweenAttempts: với broker thật, message lỗi đi qua
// retry-topic và mỗi lần xử lý lại cách lần trước ít nhất AsyncRetryDelay; lần
// thứ ba thành công nên không vào DLQ.
func TestAsyncRetryWaitsBetweenAttempts(t *testing.T) {
	brokers := testBrokers(t)
	topic := uniqueName("payments")
	createTopics(t, brokers[0], topic, topic+".retry", topic+".retry.DLQ")

	const delay = time.Second
	cfg := kafka.Config{Brokers: brokers, AsyncRetry: true, RetryMax: 3, AsyncRetryDelay: delay, DLQEnabled: true}
	sub := kafka.NewSubscriber(cfg, discardLog())
	defer sub.Close()

	var mu sync.Mutex
	var calls []time.Time
	h := func(context.Context, eventbus.Message) error {
		mu.Lock()
		defer mu.Unlock()
		calls = append(calls, time.Now())
		if len(calls) < 3 {
			return fmt.Errorf("attempt %d: downstream unavailable", len(calls))
		}
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sub.Subscribe(ctx, topic, uniqueName("group"), h); err != nil {
		t.Fatal(err)
	}
	if err := sub.Subscribe(ctx, topic+".retry", uniqueName("group-retry"), h); err != nil {
		t.Fatal(err)
	}

	pub := kafka.NewPublisher(cfg)
	defer pub.Close()
	if err := pub.Publish(ctx, topic, eventbus.Message{Key: []byte("p-1"), Value: []byte("v")}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	deadline := time.Now().Add(60 * time.Second)
	for {
		mu.Lock()
		n := len(calls)
		mu.Unlock()
		if n >= 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("handler called %d times, want 3", n)
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(2 * delay) // không có lần gọi thừa sau khi đã thành công

	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 3 {
		t.Fatalf("handler called %d times, want 3", len(calls))
	}
	for i := 1; i < len(calls); i++ {
		gap := calls[i].Sub(calls[i-1])
		t.Logf("attempt %d ran %v after the previous one", i+1, gap)
		if gap < delay-5*time.Millisecond {
			t.Errorf("attempt %d ran %v after the previous one, want >= %v", i+1, gap, delay)
		}
	}
}

func TestCheckerAgainstBroker(t *testing.T) {
	brokers := testBrokers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := kafka.NewChecker(kafka.Config{Brokers: brokers}, nil).Check(ctx); err != nil {
		t.Fatalf("Check: %v", err)
	}
}
