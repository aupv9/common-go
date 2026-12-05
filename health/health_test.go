package health_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aupv9/common-go/health"
)

func slowChecker(name string, d time.Duration, err error) health.Checker {
	return health.CheckerFunc{
		CheckerName: name,
		CheckFn: func(ctx context.Context) error {
			select {
			case <-time.After(d):
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
}

func TestReadinessParallel(t *testing.T) {
	reg := health.NewRegistry("svc", "test")
	// 3 checker mỗi cái ~50ms; chạy song song nên tổng ~50ms, không phải 150ms.
	reg.Register(
		slowChecker("a", 50*time.Millisecond, nil),
		slowChecker("b", 50*time.Millisecond, nil),
		slowChecker("c", 50*time.Millisecond, nil),
	)

	rec := httptest.NewRecorder()
	start := time.Now()
	reg.ReadinessHandler()(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	elapsed := time.Since(start)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if elapsed > 120*time.Millisecond {
		t.Errorf("elapsed = %v, expected ~50ms (parallel), not sequential", elapsed)
	}
}

func TestReadinessDetectsDown(t *testing.T) {
	reg := health.NewRegistry("svc", "test")
	reg.Register(
		slowChecker("ok", time.Millisecond, nil),
		slowChecker("bad", time.Millisecond, context.DeadlineExceeded),
	)

	rec := httptest.NewRecorder()
	reg.ReadinessHandler()(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}

	var body struct {
		Status string `json:"status"`
		Checks map[string]struct {
			Status string `json:"status"`
		} `json:"checks"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	if body.Status != "down" {
		t.Errorf("status = %q, want down", body.Status)
	}
	if body.Checks["ok"].Status != "up" || body.Checks["bad"].Status != "down" {
		t.Errorf("checks = %+v", body.Checks)
	}
}

func readiness(t *testing.T, reg *health.Registry) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	reg.ReadinessHandler()(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	var body struct {
		Reason string `json:"reason"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return rec.Code, body.Reason
}

// TestDrainFlipsReadiness: sau Drain, /readyz trả 503 (reason draining) mà không
// chạy checker; /healthz vẫn 200 để k8s không kill pod giữa lúc drain.
func TestDrainFlipsReadiness(t *testing.T) {
	var calls atomic.Int32
	reg := health.NewRegistry("svc", "test")
	reg.Register(health.CheckerFunc{CheckerName: "db", CheckFn: func(context.Context) error {
		calls.Add(1)
		return nil
	}})
	if code, _ := readiness(t, reg); code != http.StatusOK {
		t.Fatalf("before drain: %d, want 200", code)
	}
	if err := reg.Ready(context.Background()); err != nil {
		t.Fatalf("Ready before drain: %v", err)
	}

	if err := reg.Drain(context.Background()); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	before := calls.Load()
	if code, reason := readiness(t, reg); code != http.StatusServiceUnavailable || reason != "draining" {
		t.Errorf("after drain: %d %q, want 503 draining", code, reason)
	}
	if err := reg.Ready(context.Background()); !errors.Is(err, health.ErrDraining) {
		t.Errorf("Ready after drain = %v, want ErrDraining", err)
	}
	if calls.Load() != before {
		t.Error("checkers should not run while draining")
	}
	rec := httptest.NewRecorder()
	reg.LivenessHandler()(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("liveness while draining = %d, want 200", rec.Code)
	}
}

// TestDrainWaitsDelayOnce: Drain chờ DrainDelay tính từ lần gọi đầu; lần gọi sau
// (server thứ hai) chỉ chờ phần còn lại, không cộng dồn.
func TestDrainWaitsDelayOnce(t *testing.T) {
	const delay = 200 * time.Millisecond
	reg := health.NewRegistry("svc", "test", health.WithDrainDelay(delay))
	start := time.Now()
	first := make(chan time.Duration, 1)
	go func() {
		_ = reg.Drain(context.Background())
		first <- time.Since(start)
	}()
	<-reg.Draining()
	time.Sleep(50 * time.Millisecond)
	if err := reg.Drain(context.Background()); err != nil {
		t.Fatalf("second Drain: %v", err)
	}
	second := time.Since(start)
	if f := <-first; f < delay {
		t.Errorf("first Drain returned after %v, want >= %v", f, delay)
	}
	if second < delay || second > delay+150*time.Millisecond {
		t.Errorf("second Drain returned after %v, want ~%v (remaining delay only)", second, delay)
	}
	t0 := time.Now()
	_ = reg.Drain(context.Background())
	if d := time.Since(t0); d > 20*time.Millisecond {
		t.Errorf("Drain after the delay elapsed took %v, want immediate", d)
	}
}

func TestDrainHonorsContext(t *testing.T) {
	reg := health.NewRegistry("svc", "test", health.WithDrainDelay(time.Hour))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := reg.Drain(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Drain = %v, want DeadlineExceeded", err)
	}
	if code, _ := readiness(t, reg); code != http.StatusServiceUnavailable {
		t.Errorf("readiness = %d, want 503 even if the wait was cut short", code)
	}
}

func TestOnDrainHooks(t *testing.T) {
	reg := health.NewRegistry("svc", "test")
	var before, after atomic.Int32
	reg.OnDrain(func() { before.Add(1) })
	select {
	case <-reg.Draining():
		t.Fatal("Draining closed before Drain")
	default:
	}
	_ = reg.Drain(context.Background())
	_ = reg.Drain(context.Background())
	if before.Load() != 1 {
		t.Errorf("hook ran %d times, want 1", before.Load())
	}
	reg.OnDrain(func() { after.Add(1) })
	if after.Load() != 1 {
		t.Error("hook registered after drain should run immediately")
	}
}

func TestReadyReportsFailingCheckers(t *testing.T) {
	reg := health.NewRegistry("svc", "test")
	reg.Register(
		slowChecker("ok", time.Millisecond, nil),
		slowChecker("db", time.Millisecond, errors.New("connection refused")),
	)
	err := reg.Ready(context.Background())
	if err == nil || !strings.Contains(err.Error(), "db: connection refused") || strings.Contains(err.Error(), "ok") {
		t.Errorf("Ready = %v, want only the db failure", err)
	}
}
