package outboxtest_test

import (
	"testing"

	"github.com/aupv9/common-go/transport/eventbus/outbox"
	"github.com/aupv9/common-go/transport/eventbus/outbox/outboxtest"
)

// TestMemoryStoreContract: bản tham chiếu phải pass chính bộ hợp đồng của nó.
func TestMemoryStoreContract(t *testing.T) {
	outboxtest.RunStoreContract(t, func(t *testing.T) outboxtest.Harness {
		s := outboxtest.NewMemoryStore()
		return outboxtest.Harness{
			Store: s,
			Save: func(_ *testing.T, records ...outbox.Record) {
				for _, r := range records {
					s.Save(r)
				}
			},
		}
	})
}
