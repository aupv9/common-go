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

var ErrDraining = errors.New("health: draining (shutting down)")

type Checker interface {
	Name() string
	Check(ctx context.Context) error
}

type CheckerFunc struct {
	CheckerName string
	CheckFn     func(ctx context.Context) error
}

func (c CheckerFunc) Name() string                    { return c.CheckerName }
func (c CheckerFunc) Check(ctx context.Context) error { return c.CheckFn(ctx) }

type Registry struct {
	mu       sync.RWMutex
	checkers []Checker
	onDrain  []func()

	service    string
	env        string
	timeout    time.Duration
	drainDelay time.Duration

	drainOnce  sync.Once
	draining   chan struct{}
	drainUntil time.Time
}

type Option func(*Registry)

func WithDrainDelay(d time.Duration) Option {
	return func(r *Registry) {
		if d > 0 {
			r.drainDelay = d
		}
	}
}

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

func (r *Registry) Register(checkers ...Checker) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checkers = append(r.checkers, checkers...)
}

type checkResult struct {
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

type readinessResponse struct {
	Status string                 `json:"status"`
	Reason string                 `json:"reason,omitempty"`
	Checks map[string]checkResult `json:"checks,omitempty"`
}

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

func (r *Registry) Draining() <-chan struct{} { return r.draining }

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

func (r *Registry) isDraining() bool {
	select {
	case <-r.draining:
		return true
	default:
		return false
	}
}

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

func (r *Registry) LivenessHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "up"})
	}
}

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
