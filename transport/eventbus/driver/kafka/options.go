package kafka

import (
	"crypto/tls"
	"strings"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
)

const (
	defaultDialTimeout     = 10 * time.Second
	defaultBatchTimeout    = 10 * time.Millisecond
	defaultAsyncRetryDelay = 5 * time.Second
)

type Config struct {
	Brokers []string

	RetryMax     int
	RetryBackoff time.Duration

	DLQEnabled bool
	DLQSuffix  string

	AsyncRetry      bool
	RetrySuffix     string
	AsyncRetryDelay time.Duration

	Tracing bool

	Concurrency int

	DialTimeout  time.Duration
	WriteTimeout time.Duration
	ReadTimeout  time.Duration

	BatchTimeout   time.Duration
	CommitInterval time.Duration

	TLS  *tls.Config
	SASL sasl.Mechanism
}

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

func (c Config) dlqTopic(topic string) string {
	suffix := c.DLQSuffix
	if suffix == "" {
		suffix = ".DLQ"
	}
	return topic + suffix
}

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

func (c Config) dialer() *kafkago.Dialer {
	return &kafkago.Dialer{
		Timeout:       c.dialTimeout(),
		DualStack:     true,
		TLS:           c.TLS,
		SASLMechanism: c.SASL,
	}
}

func (c Config) transport() *kafkago.Transport {
	return &kafkago.Transport{
		DialTimeout: c.dialTimeout(),
		TLS:         c.TLS,
		SASL:        c.SASL,
	}
}
