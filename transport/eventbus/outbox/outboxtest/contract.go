package outboxtest

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aupv9/common-go/transport/eventbus/outbox"
)

// Harness gói một Store cần kiểm cùng cách ghi record vào kho của nó.
type Harness struct {
	Store outbox.Store
	// Save ghi các record vào kho theo đúng thứ tự, như service sẽ làm (vd
	// postgres.Save trong một transaction đã commit). Lỗi → t.Fatal.
	Save func(t *testing.T, records ...outbox.Record)
}

// RunStoreContract kiểm một Store implementation giữ đúng hợp đồng của
// outbox.Store: thứ tự, giới hạn batch, publish-then-mark, dừng ở lỗi đầu tiên,
// giữ nguyên dữ liệu và không giao trùng khi gọi song song.
//
// newHarness được gọi một lần cho mỗi sub-test và phải trả kho RỖNG (vd truncate
// bảng). Store cho DB mới chạy suite này (thường dưới build tag integration):
//
//	outboxtest.RunStoreContract(t, func(t *testing.T) outboxtest.Harness { ... })
func RunStoreContract(t *testing.T, newHarness func(t *testing.T) Harness) {
	t.Helper()
	ctx := context.Background()

	t.Run("DeliversInOrderAndMarksPublished", func(t *testing.T) {
		h := newHarness(t)
		h.Save(t, rec("t1"), rec("t2"), rec("t3"))

		got, n, err := process(ctx, h.Store, 10, nil)
		if err != nil {
			t.Fatalf("ProcessPending: %v", err)
		}
		if n != 3 || topics(got) != "t1,t2,t3" {
			t.Fatalf("delivered %q (marked %d), want t1,t2,t3 (3)", topics(got), n)
		}

		got, n, err = process(ctx, h.Store, 10, nil)
		if err != nil || n != 0 || len(got) != 0 {
			t.Fatalf("second call delivered %q (marked %d, err %v), want nothing", topics(got), n, err)
		}
	})

	t.Run("RespectsLimit", func(t *testing.T) {
		h := newHarness(t)
		h.Save(t, rec("t1"), rec("t2"), rec("t3"))

		got, n, err := process(ctx, h.Store, 2, nil)
		if err != nil || n != 2 || topics(got) != "t1,t2" {
			t.Fatalf("first batch %q (marked %d, err %v), want t1,t2", topics(got), n, err)
		}
		got, n, err = process(ctx, h.Store, 2, nil)
		if err != nil || n != 1 || topics(got) != "t3" {
			t.Fatalf("second batch %q (marked %d, err %v), want t3", topics(got), n, err)
		}
	})

	t.Run("StopsAtFirstFailureAndRetriesRest", func(t *testing.T) {
		h := newHarness(t)
		h.Save(t, rec("t1"), rec("t2"), rec("t3"))
		errBoom := errors.New("boom")

		got, n, err := process(ctx, h.Store, 10, func(m outbox.Message) error {
			if m.Topic == "t2" {
				return errBoom
			}
			return nil
		})
		if !errors.Is(err, errBoom) {
			t.Fatalf("err = %v, want the handle error", err)
		}
		if n != 1 || topics(got) != "t1,t2" {
			t.Fatalf("handled %q (marked %d), want t1,t2 with only t1 marked", topics(got), n)
		}

		got, n, err = process(ctx, h.Store, 10, nil)
		if err != nil || n != 2 || topics(got) != "t2,t3" {
			t.Fatalf("retry delivered %q (marked %d, err %v), want t2,t3", topics(got), n, err)
		}
	})

	t.Run("RoundTripsRecordFields", func(t *testing.T) {
		h := newHarness(t)
		in := outbox.Record{
			Topic:   "orders.created",
			Key:     []byte("order-1"),
			Value:   []byte(`{"id":1}`),
			Headers: map[string]string{"traceparent": "00-abc-def-01", "x-tenant": "acme"},
		}
		h.Save(t, in, outbox.Record{Topic: "bare", Value: []byte("v")})

		got, _, err := process(ctx, h.Store, 10, nil)
		if err != nil || len(got) != 2 {
			t.Fatalf("delivered %d message(s), err %v; want 2", len(got), err)
		}
		out := got[0]
		if out.Topic != in.Topic || !bytes.Equal(out.Key, in.Key) || !bytes.Equal(out.Value, in.Value) {
			t.Errorf("record = %+v, want %+v", out.Record, in)
		}
		if len(out.Headers) != len(in.Headers) {
			t.Errorf("headers = %v, want %v", out.Headers, in.Headers)
		}
		for k, v := range in.Headers {
			if out.Headers[k] != v {
				t.Errorf("header %q = %q, want %q", k, out.Headers[k], v)
			}
		}
		if out.ID == "" || out.ID == got[1].ID {
			t.Errorf("IDs = %q, %q; want non-empty and distinct", out.ID, got[1].ID)
		}
		if len(got[1].Key) != 0 || len(got[1].Headers) != 0 {
			t.Errorf("bare record came back with key %q headers %v", got[1].Key, got[1].Headers)
		}
	})

	t.Run("ConcurrentCallersNeverShareAMessage", func(t *testing.T) {
		h := newHarness(t)
		const total, workers, limit = 40, 4, 5
		recs := make([]outbox.Record, total)
		for i := range recs {
			recs[i] = rec("t" + strconv.Itoa(i))
		}
		h.Save(t, recs...)

		var (
			mu        sync.Mutex
			counts    = map[string]int{}
			delivered int
			wg        sync.WaitGroup
		)
		deadline := time.Now().Add(15 * time.Second)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(deadline) {
					n, err := h.Store.ProcessPending(ctx, limit, func(_ context.Context, m outbox.Message) error {
						time.Sleep(time.Millisecond) // giữ khoá lâu hơn để các lời gọi chồng lên nhau
						mu.Lock()
						counts[m.ID]++
						delivered++
						mu.Unlock()
						return nil
					})
					if err != nil {
						t.Errorf("ProcessPending: %v", err)
						return
					}
					mu.Lock()
					finished := delivered >= total
					mu.Unlock()
					if finished {
						return
					}
					if n == 0 { // phần còn lại đang bị lời gọi khác giữ
						time.Sleep(2 * time.Millisecond)
					}
				}
			}()
		}
		wg.Wait()

		for id, c := range counts {
			if c > 1 {
				t.Errorf("message %s delivered %d times", id, c)
			}
		}
		if len(counts) != total {
			t.Errorf("delivered %d distinct messages, want %d", len(counts), total)
		}
	})
}

// rec tạo record tối thiểu với topic cho trước.
func rec(topic string) outbox.Record {
	return outbox.Record{Topic: topic, Value: []byte("payload-" + topic)}
}

// process gọi ProcessPending, ghi lại các message được giao cho handle; fail (có
// thể nil) quyết định lỗi trả về cho từng message.
func process(ctx context.Context, s outbox.Store, limit int, fail func(outbox.Message) error) ([]outbox.Message, int, error) {
	var seen []outbox.Message
	n, err := s.ProcessPending(ctx, limit, func(_ context.Context, m outbox.Message) error {
		seen = append(seen, m)
		if fail != nil {
			return fail(m)
		}
		return nil
	})
	return seen, n, err
}

func topics(msgs []outbox.Message) string {
	parts := make([]string, len(msgs))
	for i, m := range msgs {
		parts[i] = m.Topic
	}
	return strings.Join(parts, ",")
}
