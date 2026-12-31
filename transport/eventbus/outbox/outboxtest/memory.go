package outboxtest

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/aupv9/common-go/transport/eventbus/outbox"
)

type MemoryStore struct {
	mu          sync.Mutex
	nextID      int64
	pending     []outbox.Message
	inFlight    map[string]bool
	published   []publishedMessage
	quarantined []outbox.Message
}

type publishedMessage struct {
	msg outbox.Message
	at  time.Time
}

var (
	_ outbox.Store  = (*MemoryStore)(nil)
	_ outbox.Purger = (*MemoryStore)(nil)
)

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{inFlight: map[string]bool{}}
}

func (s *MemoryStore) Save(r outbox.Record) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	id := strconv.FormatInt(s.nextID, 10)
	s.pending = append(s.pending, outbox.Message{ID: id, Record: cloneRecord(r)})
	return id
}

func (s *MemoryStore) Pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending)
}

func (s *MemoryStore) Published() []outbox.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]outbox.Message, len(s.published))
	for i, p := range s.published {
		out[i] = cloneMessage(p.msg)
	}
	return out
}

func (s *MemoryStore) Quarantined() []outbox.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]outbox.Message, len(s.quarantined))
	for i, m := range s.quarantined {
		out[i] = cloneMessage(m)
	}
	return out
}

type outcome int

const (
	untouched outcome = iota
	markPublished
	markQuarantined
	markFailed
)

func (s *MemoryStore) ProcessPending(ctx context.Context, limit int, handle outbox.HandleFunc) (int, error) {
	if limit <= 0 {
		return 0, nil
	}

	s.mu.Lock()
	var batch []outbox.Message
	for _, m := range s.pending {
		if len(batch) == limit {
			break
		}
		if s.inFlight[m.ID] {
			continue
		}
		s.inFlight[m.ID] = true
		batch = append(batch, cloneMessage(m))
	}
	s.mu.Unlock()

	results := make([]outcome, len(batch))
	published := 0
	var handleErr error
	for i, m := range batch {
		err := handle(ctx, m)
		switch {
		case err == nil:
			results[i] = markPublished
			published++
			continue
		case errors.Is(err, outbox.ErrQuarantine):
			results[i] = markQuarantined
			continue
		}
		results[i] = markFailed
		handleErr = err
		break
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for i, m := range batch {
		delete(s.inFlight, m.ID)
		switch results[i] {
		case markPublished:
			if pm, ok := s.takePending(m.ID); ok {
				s.published = append(s.published, publishedMessage{msg: pm, at: now})
			}
		case markQuarantined:
			if qm, ok := s.takePending(m.ID); ok {
				qm.Attempts++
				s.quarantined = append(s.quarantined, qm)
			}
		case markFailed:
			s.incAttempts(m.ID)
		}
	}
	return published, handleErr
}

func (s *MemoryStore) PurgePublished(_ context.Context, before time.Time, limit int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := s.published[:0]
	purged := 0
	for _, p := range s.published {
		if purged < limit && p.at.Before(before) {
			purged++
			continue
		}
		kept = append(kept, p)
	}
	s.published = kept
	return purged, nil
}

func (s *MemoryStore) takePending(id string) (outbox.Message, bool) {
	for i, m := range s.pending {
		if m.ID == id {
			s.pending = append(s.pending[:i], s.pending[i+1:]...)
			return m, true
		}
	}
	return outbox.Message{}, false
}

func (s *MemoryStore) incAttempts(id string) {
	for i := range s.pending {
		if s.pending[i].ID == id {
			s.pending[i].Attempts++
			return
		}
	}
}

func cloneMessage(m outbox.Message) outbox.Message {
	return outbox.Message{ID: m.ID, Attempts: m.Attempts, Record: cloneRecord(m.Record)}
}

func cloneRecord(r outbox.Record) outbox.Record {
	out := outbox.Record{Topic: r.Topic}
	if r.Key != nil {
		out.Key = append([]byte(nil), r.Key...)
	}
	if r.Value != nil {
		out.Value = append([]byte(nil), r.Value...)
	}
	if r.Headers != nil {
		out.Headers = make(map[string]string, len(r.Headers))
		for k, v := range r.Headers {
			out.Headers[k] = v
		}
	}
	return out
}
