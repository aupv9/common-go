package httpclient

import (
	"bytes"
	"context"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"
)

var idempotentMethods = map[string]struct{}{
	http.MethodGet:     {},
	http.MethodHead:    {},
	http.MethodPut:     {},
	http.MethodDelete:  {},
	http.MethodOptions: {},
	http.MethodTrace:   {},
}

func DefaultRetryPolicy(req *http.Request, resp *http.Response, err error) bool {
	if _, ok := idempotentMethods[req.Method]; !ok {
		return false
	}
	if err != nil {
		return true
	}
	switch resp.StatusCode {
	case http.StatusTooManyRequests,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	}
	return false
}

type retryTransport struct {
	base        http.RoundTripper
	maxRetries  int
	baseBackoff time.Duration
	maxBackoff  time.Duration
	policy      RetryPolicy
	perAttempt  time.Duration
}

func (t *retryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	outReq := req.Clone(ctx)

	if outReq.Body != nil && outReq.Body != http.NoBody && outReq.GetBody == nil {
		body, err := io.ReadAll(outReq.Body)
		_ = outReq.Body.Close()
		if err != nil {
			return nil, err
		}
		outReq.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(body)), nil
		}
		outReq.Body, _ = outReq.GetBody()
	}

	var resp *http.Response
	var err error
	for attempt := 0; ; attempt++ {
		attemptReq := outReq
		var cancel context.CancelFunc
		if t.perAttempt > 0 {
			var actx context.Context
			actx, cancel = context.WithTimeout(ctx, t.perAttempt)
			attemptReq = outReq.WithContext(actx)
		}

		resp, err = t.base.RoundTrip(attemptReq)

		if attempt >= t.maxRetries || !t.policy(outReq, resp, err) {
			return finalizeAttempt(resp, err, cancel)
		}

		drain(resp)
		if cancel != nil {
			cancel()
		}

		wait := t.backoff(attempt, resp)
		if !sleepCtx(ctx, wait) {
			return resp, ctx.Err()
		}

		if outReq.GetBody != nil {
			newBody, gErr := outReq.GetBody()
			if gErr != nil {
				return resp, gErr
			}
			outReq.Body = newBody
		}
	}
}

func finalizeAttempt(resp *http.Response, err error, cancel context.CancelFunc) (*http.Response, error) {
	if cancel == nil {
		return resp, err
	}
	if resp == nil || resp.Body == nil {
		cancel()
		return resp, err
	}
	resp.Body = &cancelOnClose{ReadCloser: resp.Body, cancel: cancel}
	return resp, err
}

type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

func (t *retryTransport) backoff(attempt int, resp *http.Response) time.Duration {
	if resp != nil {
		if d, ok := parseRetryAfter(resp.Header.Get("Retry-After")); ok {
			return d
		}
	}
	d := t.baseBackoff << attempt
	if d <= 0 || d > t.maxBackoff {
		d = t.maxBackoff
	}
	return withJitter(d)
}

func withJitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	half := d / 2
	return half + time.Duration(rand.Int64N(int64(half)+1))
}

func parseRetryAfter(v string) (time.Duration, bool) {
	if v == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second, true
	}
	return 0, false
}

func drain(resp *http.Response) {
	if resp == nil || resp.Body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
