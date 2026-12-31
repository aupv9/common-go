package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type Record struct {
	Topic   string
	Key     []byte
	Value   []byte
	Headers map[string]string
}

type Message struct {
	ID       string
	Attempts int
	Record
}

var ErrQuarantine = errors.New("outbox: message quarantined")

func Quarantine(err error) error {
	return fmt.Errorf("%w: %w", ErrQuarantine, err)
}

type HandleFunc func(ctx context.Context, m Message) error

type Store interface {
	ProcessPending(ctx context.Context, limit int, handle HandleFunc) (int, error)
}

type Purger interface {
	PurgePublished(ctx context.Context, before time.Time, limit int) (int, error)
}
