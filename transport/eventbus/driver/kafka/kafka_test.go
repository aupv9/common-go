package kafka

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/aupv9/common-go/transport/eventbus"
)

func TestDefaultConfig(t *testing.T) {
	c := DefaultConfig()
	if len(c.Brokers) == 0 {
		t.Error("expected default broker")
	}
	if c.RetryMax != 3 {
		t.Errorf("RetryMax = %d, want 3", c.RetryMax)
	}
	if !c.DLQEnabled {
		t.Error("DLQ should be enabled by default")
	}
	if c.RetryBackoff != 200*time.Millisecond {
		t.Errorf("RetryBackoff = %v", c.RetryBackoff)
	}
}

func TestDLQTopic(t *testing.T) {
	c := Config{DLQSuffix: ".DLQ"}
	if got := c.dlqTopic("orders.created"); got != "orders.created.DLQ" {
		t.Errorf("dlqTopic = %q", got)
	}

	// Suffix rỗng → mặc định ".DLQ".
	c2 := Config{}
	if got := c2.dlqTopic("x"); got != "x.DLQ" {
		t.Errorf("dlqTopic empty suffix = %q", got)
	}
}

func TestHeaderConversionRoundTrip(t *testing.T) {
	in := map[string]string{"traceparent": "abc", "x-request-id": "r1"}
	out := fromKafkaHeaders(toKafkaHeaders(in))
	if len(out) != len(in) {
		t.Fatalf("len = %d, want %d", len(out), len(in))
	}
	for k, v := range in {
		if out[k] != v {
			t.Errorf("header %q = %q, want %q", k, out[k], v)
		}
	}
}

func TestHeaderConversionEmpty(t *testing.T) {
	if toKafkaHeaders(nil) != nil {
		t.Error("toKafkaHeaders(nil) should be nil")
	}
	if fromKafkaHeaders(nil) != nil {
		t.Error("fromKafkaHeaders(nil) should be nil")
	}
}

// TestClassifyWriteError: lỗi gắn với chính message (quá lớn, topic không hợp
// lệ) được bọc eventbus.ErrPermanent; lỗi tạm thời giữ nguyên.
func TestClassifyWriteError(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		permanent bool
	}{
		{name: "nil", err: nil},
		{name: "broker-side size limit", err: kafkago.WriteErrors{kafkago.MessageSizeTooLarge}, permanent: true},
		{name: "client-side size limit", err: kafkago.WriteErrors{kafkago.MessageTooLargeError{}}, permanent: true},
		{name: "invalid topic", err: kafkago.InvalidTopic, permanent: true},
		{name: "leader not available", err: kafkago.WriteErrors{kafkago.LeaderNotAvailable}},
		{name: "authorization (may be fixed by ACL)", err: kafkago.TopicAuthorizationFailed},
		{name: "network", err: io.ErrUnexpectedEOF},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := classifyWriteError(tt.err)
			if tt.err == nil {
				if got != nil {
					t.Fatalf("classifyWriteError(nil) = %v", got)
				}
				return
			}
			if errors.Is(got, eventbus.ErrPermanent) != tt.permanent {
				t.Errorf("permanent = %v, want %v (err %v)", !tt.permanent, tt.permanent, got)
			}
			// Lỗi gốc vẫn còn trong chuỗi lỗi sau khi bọc.
			if !strings.Contains(got.Error(), tt.err.Error()) {
				t.Errorf("original error lost: %v", got)
			}
		})
	}
}
