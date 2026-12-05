// Package kafka là driver Kafka (segmentio/kafka-go) cho eventbus: Publisher
// ghi message, Subscriber nhận theo consumer group với at-least-once, retry và
// dead-letter queue. Trace context tự propagate qua message header.
package kafka

import (
	"context"
	"errors"
	"fmt"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/aupv9/common-go/transport/eventbus"
)

// tracerName là instrumentation scope cho span của driver.
const tracerName = "github.com/aupv9/common-go/transport/eventbus/driver/kafka"

// Publisher implement eventbus.Publisher trên *kafka.Writer.
type Publisher struct {
	cfg    Config
	writer *kafkago.Writer
	tracer trace.Tracer
}

// NewPublisher tạo Publisher. Balancer Hash để cùng Key → cùng partition (giữ
// thứ tự theo key). Topic set per-message nên một writer phục vụ mọi topic.
// BatchTimeout mặc định 10ms (thay vì 1s của kafka-go) để Publish đồng bộ không
// phải chờ gom batch; TLS/SASL đi qua Transport.
func NewPublisher(cfg Config) *Publisher {
	return &Publisher{
		cfg: cfg,
		writer: &kafkago.Writer{
			Addr:                   kafkago.TCP(cfg.Brokers...),
			Balancer:               &kafkago.Hash{},
			BatchTimeout:           cfg.batchTimeout(),
			ReadTimeout:            cfg.ReadTimeout,
			WriteTimeout:           cfg.WriteTimeout,
			RequiredAcks:           kafkago.RequireAll,
			AllowAutoTopicCreation: true,
			Transport:              cfg.transport(),
		},
		tracer: otel.Tracer(tracerName),
	}
}

// Publish inject trace context vào headers, (tuỳ chọn) mở producer span và ghi
// message tới topic.
func (p *Publisher) Publish(ctx context.Context, topic string, msg eventbus.Message) error {
	if p.cfg.Tracing {
		var span trace.Span
		ctx, span = p.tracer.Start(ctx, topic+" publish", trace.WithSpanKind(trace.SpanKindProducer))
		defer span.End()
	}

	eventbus.InjectTrace(ctx, &msg)

	err := p.writer.WriteMessages(ctx, kafkago.Message{
		Topic:   topic,
		Key:     msg.Key,
		Value:   msg.Value,
		Headers: toKafkaHeaders(msg.Headers),
	})
	return classifyWriteError(err)
}

// permanentCodes là mã lỗi Kafka gắn với chính message: gửi lại y nguyên vẫn lỗi.
// Lỗi phân quyền/topic chưa tồn tại không nằm ở đây vì có thể tự hết (sửa ACL,
// topic được tạo).
var permanentCodes = map[kafkago.Error]bool{
	kafkago.MessageSizeTooLarge: true,
	kafkago.RecordListTooLarge:  true,
	kafkago.InvalidRecord:       true,
	kafkago.InvalidTopic:        true,
}

// classifyWriteError bọc eventbus.ErrPermanent quanh lỗi do chính message (kể cả
// MessageTooLargeError phía client). kafka-go gói lỗi từng message trong
// WriteErrors (không hỗ trợ errors.As đi vào trong) nên phải duyệt tay.
func classifyWriteError(err error) error {
	if err == nil {
		return nil
	}
	candidates := []error{err}
	var we kafkago.WriteErrors
	if errors.As(err, &we) {
		candidates = we
	}
	for _, e := range candidates {
		if e == nil {
			continue
		}
		var tooLarge kafkago.MessageTooLargeError
		var code kafkago.Error
		if errors.As(e, &tooLarge) || (errors.As(e, &code) && permanentCodes[code]) {
			return fmt.Errorf("%w: %w", eventbus.ErrPermanent, err)
		}
	}
	return err
}

// Close flush buffer và đóng writer.
func (p *Publisher) Close() error { return p.writer.Close() }

// toKafkaHeaders chuyển map header sang []kafka.Header.
func toKafkaHeaders(h map[string]string) []kafkago.Header {
	if len(h) == 0 {
		return nil
	}
	out := make([]kafkago.Header, 0, len(h))
	for k, v := range h {
		out = append(out, kafkago.Header{Key: k, Value: []byte(v)})
	}
	return out
}

// fromKafkaHeaders chuyển []kafka.Header sang map header.
func fromKafkaHeaders(h []kafkago.Header) map[string]string {
	if len(h) == 0 {
		return nil
	}
	out := make(map[string]string, len(h))
	for _, kv := range h {
		out[kv.Key] = string(kv.Value)
	}
	return out
}
