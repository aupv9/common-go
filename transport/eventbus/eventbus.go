package eventbus

import (
	"context"
	"errors"
)

var ErrPermanent = errors.New("eventbus: permanent publish error")

type Message struct {
	Key     []byte
	Value   []byte
	Headers map[string]string
}

type Handler func(ctx context.Context, msg Message) error

type Publisher interface {
	Publish(ctx context.Context, topic string, msg Message) error
	Close() error
}

type Subscriber interface {
	Subscribe(ctx context.Context, topic, group string, h Handler) error
	Close() error
}
