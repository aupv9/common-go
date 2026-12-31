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

const tracerName = "github.com/aupv9/common-go/transport/eventbus/driver/kafka"

type Publisher struct {
	cfg    Config
	writer *kafkago.Writer
	tracer trace.Tracer
}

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

var permanentCodes = map[kafkago.Error]bool{
	kafkago.MessageSizeTooLarge: true,
	kafkago.RecordListTooLarge:  true,
	kafkago.InvalidRecord:       true,
	kafkago.InvalidTopic:        true,
}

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

func (p *Publisher) Close() error { return p.writer.Close() }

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
