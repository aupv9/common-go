// Package health cung cấp liveness/readiness/build-info qua HTTP.
//
//   - /healthz  : liveness — process còn sống (luôn 200 nếu phục vụ được).
//   - /readyz   : readiness — chạy mọi Checker đã đăng ký (db, eventbus...).
//   - /info     : build info (version, commit, build time).
//
// Các module khác (database, eventbus...) tự Register checker của mình vào
// Registry để góp mặt trong readiness.
//
// Graceful shutdown trên Kubernetes: khi pod nhận SIGTERM, k8s gỡ pod khỏi
// Service/Endpoints song song và mất vài giây mới lan tới mọi kube-proxy/ingress;
// trong lúc đó traffic vẫn tới. Drain chuyển readiness sang 503 (gRPC health:
// NOT_SERVING) rồi chờ DrainDelay trước khi server dừng nhận kết nối, để request
// tới muộn vẫn được phục vụ thay vì bị từ chối. Module httpserver/grpcserver tự
// gọi Drain trong OnStop.
package health

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// ErrDraining là lỗi readiness khi Registry đang drain (service đang tắt).
var ErrDraining = errors.New("health: draining (shutting down)")

// Checker kiểm tra sức khoẻ của một dependency.
type Checker interface {
	// Name định danh checker (xuất hiện trong response).
	Name() string
	// Check trả nil nếu khoẻ; lỗi nếu không.
	Check(ctx context.Context) error
}

// CheckerFunc adapter cho hàm thuần.
type CheckerFunc struct {
	CheckerName string
	CheckFn     func(ctx context.Context) error
}

func (c CheckerFunc) Name() string                    { return c.CheckerName }
func (c CheckerFunc) Check(ctx context.Context) error { return c.CheckFn(ctx) }

// Registry giữ tập checker cho readiness, metadata cho /info và trạng thái drain.
type Registry struct {
	mu       sync.RWMutex
	checkers []Checker
	onDrain  []func()

	service    string
	env        string
	timeout    time.Duration
	drainDelay time.Duration

	drainOnce  sync.Once
	draining   chan struct{} // đóng khi bắt đầu drain
	drainUntil time.Time     // ghi một lần trong drainOnce
}

// Option tinh chỉnh Registry.
type Option func(*Registry)

// WithDrainDelay đặt thời gian chờ sau khi readiness chuyển sang 503 và trước
// khi server dừng nhận kết nối (mặc định 0 = không chờ). Trên Kubernetes nên đặt
// 5–10s (lớn hơn thời gian Endpoints lan truyền) — hoặc dùng preStop sleep.
// Tổng DrainDelay + shutdown timeout phải nhỏ hơn terminationGracePeriodSeconds
// và fx.StopTimeout (mặc định 15s).
func WithDrainDelay(d time.Duration) Option {
	return func(r *Registry) {
		if d > 0 {
			r.drainDelay = d
		}
	}
}

// NewRegistry tạo registry. service/env hiển thị trong /info. Toàn bộ readiness
// check chạy trong hạn 5s.
func NewRegistry(service, env string, opts ...Option) *Registry {
	r := &Registry{
		service:  service,
		env:      env,
		timeout:  5 * time.Second,
		draining: make(chan struct{}),
	}
	for _, o := range opts {
		o(r)
	}
	return r
}

// Register thêm một hoặc nhiều checker (thread-safe).
func (r *Registry) Register(checkers ...Checker) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checkers = append(r.checkers, checkers...)
}

// checkResult cho từng dependency.
type checkResult struct {
	Status string `json:"status"` // "up" | "down"
	Error  string `json:"error,omitempty"`
}

type readinessResponse struct {
	Status string                 `json:"status"`           // "up" | "down"
	Reason string                 `json:"reason,omitempty"` // "draining" khi đang tắt
	Checks map[string]checkResult `json:"checks,omitempty"`
}

// OnDrain đăng ký hàm chạy (đồng bộ, một lần) ngay khi drain bắt đầu — vd tắt
// keep-alive HTTP, đặt gRPC health NOT_SERVING. Đăng ký khi đã drain thì hàm
// chạy ngay.
func (r *Registry) OnDrain(fn func()) {
	r.mu.Lock()
	select {
	case <-r.draining:
		r.mu.Unlock()
		fn()
		return
	default:
	}
	r.onDrain = append(r.onDrain, fn)
	r.mu.Unlock()
}

// Draining trả channel được đóng khi drain bắt đầu.
func (r *Registry) Draining() <-chan struct{} { return r.draining }

// Drain bắt đầu drain (lần gọi đầu tiên): readiness từ đây luôn báo down với
// ErrDraining, các hàm OnDrain được gọi; rồi chờ tới hết DrainDelay tính từ lúc
// bắt đầu. Gọi lại (vd server thứ hai trong cùng process) không chờ thêm: chỉ
// chờ phần còn lại của DrainDelay. Trả ctx.Err() nếu ctx hết hạn trước.
func (r *Registry) Drain(ctx context.Context) error {
	r.drainOnce.Do(func() {
		r.mu.Lock()
		r.drainUntil = time.Now().Add(r.drainDelay)
		close(r.draining)
		hooks := r.onDrain
		r.onDrain = nil
		r.mu.Unlock()
		for _, fn := range hooks {
			fn()
		}
	})
	wait := time.Until(r.drainUntil)
	if wait <= 0 {
		return nil
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// isDraining báo đã bắt đầu drain chưa.
func (r *Registry) isDraining() bool {
	select {
	case <-r.draining:
		return true
	default:
		return false
	}
}

// Ready chạy mọi checker (như /readyz) và trả nil nếu tất cả up; ErrDraining nếu
// đang drain; ngược lại lỗi gộp của các checker down. Dùng cho transport khác
// HTTP (vd gRPC health).
func (r *Registry) Ready(ctx context.Context) error {
	if r.isDraining() {
		return ErrDraining
	}
	checkers, results := r.runChecks(ctx)
	var errs []error
	for i, c := range checkers {
		if results[i].Status == "down" {
			errs = append(errs, fmt.Errorf("%s: %s", c.Name(), results[i].Error))
		}
	}
	return errors.Join(errs...)
}

// runChecks chạy mọi checker SONG SONG (mỗi checker một goroutine) trong hạn
// timeout dùng chung, để tổng latency = checker chậm nhất.
func (r *Registry) runChecks(ctx context.Context) ([]Checker, []checkResult) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	r.mu.RLock()
	checkers := make([]Checker, len(r.checkers))
	copy(checkers, r.checkers)
	r.mu.RUnlock()

	results := make([]checkResult, len(checkers))
	var wg sync.WaitGroup
	wg.Add(len(checkers))
	for i, c := range checkers {
		go func(i int, c Checker) {
			defer wg.Done()
			if err := c.Check(ctx); err != nil {
				results[i] = checkResult{Status: "down", Error: err.Error()}
				return
			}
			results[i] = checkResult{Status: "up"}
		}(i, c)
	}
	wg.Wait()
	return checkers, results
}

// LivenessHandler luôn trả 200 khi process phục vụ được.
func (r *Registry) LivenessHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "up"})
	}
}

// ReadinessHandler chạy mọi checker song song (xem runChecks); 200 nếu tất cả
// up, 503 nếu có cái down. Khi đang drain trả 503 ngay (reason "draining"),
// không chạy checker.
func (r *Registry) ReadinessHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if r.isDraining() {
			writeJSON(w, http.StatusServiceUnavailable, readinessResponse{Status: "down", Reason: "draining"})
			return
		}
		checkers, results := r.runChecks(req.Context())

		resp := readinessResponse{Status: "up", Checks: map[string]checkResult{}}
		code := http.StatusOK
		for i, c := range checkers {
			resp.Checks[c.Name()] = results[i]
			if results[i].Status == "down" {
				resp.Status = "down"
				code = http.StatusServiceUnavailable
			}
		}
		writeJSON(w, code, resp)
	}
}

// InfoHandler trả build info.
func (r *Registry) InfoHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, BuildInfo{
			Service:   r.service,
			Version:   Version,
			Commit:    Commit,
			BuildTime: BuildTime,
			Env:       r.env,
		})
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
