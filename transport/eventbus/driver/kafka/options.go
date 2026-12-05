package kafka

import (
	"crypto/tls"
	"strings"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
)

// Giá trị mặc định khi Config để trống (kể cả khi không dựng từ DefaultConfig).
const (
	defaultDialTimeout = 10 * time.Second
	// defaultBatchTimeout: kafka-go mặc định 1s, khiến Publish đồng bộ một message
	// chờ tới ~1s để gom batch. 10ms giữ được batching khi tải cao mà không thêm
	// độ trễ đáng kể khi tải thấp.
	defaultBatchTimeout = 10 * time.Millisecond
	// defaultAsyncRetryDelay: đủ để vượt qua sự cố ngắn (pod restart, mạng chập
	// chờn) — RetryMax 3 cho cửa sổ ~15s trước khi vào DLQ.
	defaultAsyncRetryDelay = 5 * time.Second
)

// Config cấu hình driver Kafka cho cả Publisher lẫn Subscriber.
type Config struct {
	Brokers []string

	// Retry handler ở phía consumer.
	RetryMax     int           // số lần thử lại handler trước khi bỏ/đẩy DLQ
	RetryBackoff time.Duration // backoff giữa các lần thử

	// Dead-letter queue: khi handler fail hết retry, đẩy message sang topic
	// "<topic><DLQSuffix>" rồi commit để không kẹt partition.
	DLQEnabled bool
	DLQSuffix  string

	// AsyncRetry: thay vì retry inline (sleep chặn partition), đẩy message thất
	// bại sang retry-topic "<topic><RetrySuffix>" kèm header đếm lần, commit ngay.
	// Service PHẢI Subscribe cả retry-topic với cùng handler;
	// vượt RetryMax → DLQ. RetryMax khi đó là số lần retry async tối đa.
	AsyncRetry  bool
	RetrySuffix string
	// AsyncRetryDelay là độ trễ trước mỗi lần xử lý lại từ retry-topic (mặc định
	// 5s). Message đẩy sang retry-topic mang header x-retry-not-before; consumer
	// chờ tới hạn mới gọi handler. Độ trễ cố định (không tăng dần) để message
	// trong retry-topic tới hạn đúng theo thứ tự offset — chờ message đầu hàng
	// không làm message phía sau trễ quá hạn của nó.
	AsyncRetryDelay time.Duration

	// Tracing bật producer/consumer span (otel).
	Tracing bool

	// Concurrency là số reader song song cho mỗi Subscribe (mỗi reader nhận một
	// tập partition khác nhau trong group → tăng throughput, giữ thứ tự trong
	// từng partition). Mặc định 1.
	Concurrency int

	// DialTimeout là hạn mở kết nối tới broker, gồm cả TLS handshake và xác thực
	// SASL (mặc định 10s).
	DialTimeout time.Duration
	// WriteTimeout/ReadTimeout: hạn ghi request và đọc response của writer;
	// ReadTimeout cũng là hạn chờ đọc một batch message của reader.
	WriteTimeout time.Duration
	ReadTimeout  time.Duration

	// BatchTimeout là thời gian tối đa writer gom message thành batch trước khi
	// gửi (mặc định 10ms).
	BatchTimeout time.Duration
	// CommitInterval: 0 (mặc định) = commit offset đồng bộ sau mỗi message — an
	// toàn nhất. > 0 = commit gộp định kỳ: throughput cao hơn, nhưng crash có thể
	// khiến các message trong khoảng chưa commit được xử lý lại.
	CommitInterval time.Duration

	// TLS cấu hình kết nối TLS tới broker (nil = plaintext). Dựng bằng
	// tlsconfig.ClientConfig.Build.
	TLS *tls.Config
	// SASL là cơ chế xác thực tới broker (nil = không xác thực). Dựng bằng
	// NewSASLMechanism (PLAIN, SCRAM) hoặc tự cấp cơ chế khác (vd AWS MSK IAM).
	SASL sasl.Mechanism
}

// DefaultConfig trả cấu hình mặc định hợp lý.
func DefaultConfig() Config {
	return Config{
		Brokers:         []string{"localhost:9092"},
		RetryMax:        3,
		RetryBackoff:    200 * time.Millisecond,
		DLQEnabled:      true,
		DLQSuffix:       ".DLQ",
		AsyncRetry:      false,
		RetrySuffix:     ".retry",
		AsyncRetryDelay: defaultAsyncRetryDelay,
		Tracing:         false,
		Concurrency:     1,
		DialTimeout:     defaultDialTimeout,
		WriteTimeout:    10 * time.Second,
		ReadTimeout:     10 * time.Second,
		BatchTimeout:    defaultBatchTimeout,
	}
}

// dlqTopic trả tên DLQ topic cho một topic gốc.
func (c Config) dlqTopic(topic string) string {
	suffix := c.DLQSuffix
	if suffix == "" {
		suffix = ".DLQ"
	}
	return topic + suffix
}

// retryTopic trả tên retry topic; idempotent — nếu topic đã là retry-topic thì
// giữ nguyên (message tái xử lý cùng một retry-topic tới khi vượt RetryMax → DLQ).
func (c Config) retryTopic(topic string) string {
	suffix := c.RetrySuffix
	if suffix == "" {
		suffix = ".retry"
	}
	if strings.HasSuffix(topic, suffix) {
		return topic
	}
	return topic + suffix
}

func (c Config) dialTimeout() time.Duration {
	if c.DialTimeout > 0 {
		return c.DialTimeout
	}
	return defaultDialTimeout
}

func (c Config) asyncRetryDelay() time.Duration {
	if c.AsyncRetryDelay > 0 {
		return c.AsyncRetryDelay
	}
	return defaultAsyncRetryDelay
}

func (c Config) batchTimeout() time.Duration {
	if c.BatchTimeout > 0 {
		return c.BatchTimeout
	}
	return defaultBatchTimeout
}

// dialer dựng kafka-go Dialer (dùng cho reader và health check) mang TLS/SASL.
func (c Config) dialer() *kafkago.Dialer {
	return &kafkago.Dialer{
		Timeout:       c.dialTimeout(),
		DualStack:     true,
		TLS:           c.TLS,
		SASLMechanism: c.SASL,
	}
}

// transport dựng kafka-go Transport (dùng cho writer) mang TLS/SASL.
func (c Config) transport() *kafkago.Transport {
	return &kafkago.Transport{
		DialTimeout: c.dialTimeout(),
		TLS:         c.TLS,
		SASL:        c.SASL,
	}
}
