package httpserver_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/aupv9/common-go/transport/httpserver"
	"github.com/aupv9/common-go/transport/httpserver/middleware"
)

func TestSecurityHeaders(t *testing.T) {
	srv := newTestServer(t, httpserver.WithSecurityHeaders(false))
	srv.Engine().GET("/x", func(c *gin.Context) { c.Status(http.StatusOK) })

	rec := httptest.NewRecorder()
	srv.Engine().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/x", nil))
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Error("missing X-Content-Type-Options")
	}
	if rec.Header().Get("X-Frame-Options") != "DENY" {
		t.Error("missing X-Frame-Options")
	}
}

func TestRateLimit(t *testing.T) {
	srv := newTestServer(t, httpserver.WithRateLimit(middleware.RateLimitConfig{
		RPS:   1,
		Burst: 2,
		TTL:   time.Minute,
	}))
	srv.Engine().GET("/x", func(c *gin.Context) { c.Status(http.StatusOK) })

	codes := make([]int, 0, 4)
	for i := 0; i < 4; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/x", nil)
		req.RemoteAddr = "10.0.0.1:1234"
		srv.Engine().ServeHTTP(rec, req)
		codes = append(codes, rec.Code)
	}
	// Burst 2 → 2 request đầu OK, sau đó 429.
	if codes[0] != 200 || codes[1] != 200 {
		t.Errorf("first two = %v, want 200,200", codes[:2])
	}
	if codes[3] != http.StatusTooManyRequests {
		t.Errorf("4th = %d, want 429", codes[3])
	}
}

// TestRateLimitIgnoresSpoofedForwardedFor: mặc định không tin proxy nào, nên
// client đổi X-Forwarded-For mỗi request cũng không né được limit theo IP.
func TestRateLimitIgnoresSpoofedForwardedFor(t *testing.T) {
	srv := newTestServer(t, httpserver.WithRateLimit(middleware.RateLimitConfig{
		RPS:     1,
		Burst:   1,
		TTL:     time.Minute,
		Context: t.Context(),
	}))
	srv.Engine().GET("/x", func(c *gin.Context) { c.Status(http.StatusOK) })

	codes := make([]int, 0, 3)
	for _, spoofed := range []string{"1.1.1.1", "2.2.2.2", "3.3.3.3"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/x", nil)
		req.RemoteAddr = "198.51.100.9:4321"
		req.Header.Set("X-Forwarded-For", spoofed)
		req.Header.Set("X-Real-IP", spoofed)
		srv.Engine().ServeHTTP(rec, req)
		codes = append(codes, rec.Code)
	}
	if codes[0] != http.StatusOK || codes[1] != http.StatusTooManyRequests || codes[2] != http.StatusTooManyRequests {
		t.Errorf("codes = %v, want [200 429 429]", codes)
	}
}

func TestClientIPTrustedProxies(t *testing.T) {
	tests := []struct {
		name   string
		opts   []httpserver.Option
		remote string
		wantIP string
	}{
		{name: "default ignores forwarded headers", remote: "198.51.100.9:4321", wantIP: "198.51.100.9"},
		{
			name:   "trusted proxy honours X-Forwarded-For",
			opts:   []httpserver.Option{httpserver.WithTrustedProxies("10.0.0.0/8")},
			remote: "10.1.2.3:4321", wantIP: "203.0.113.7",
		},
		{
			name:   "untrusted peer still ignored",
			opts:   []httpserver.Option{httpserver.WithTrustedProxies("10.0.0.0/8")},
			remote: "198.51.100.9:4321", wantIP: "198.51.100.9",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := newTestServer(t, tt.opts...)
			srv.Engine().GET("/ip", func(c *gin.Context) { c.String(http.StatusOK, c.ClientIP()) })

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/ip", nil)
			req.RemoteAddr = tt.remote
			req.Header.Set("X-Forwarded-For", "203.0.113.7")
			srv.Engine().ServeHTTP(rec, req)
			if got := rec.Body.String(); got != tt.wantIP {
				t.Errorf("ClientIP = %q, want %q", got, tt.wantIP)
			}
		})
	}
}

func TestNewRejectsInvalidTrustedProxy(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if _, err := httpserver.New(log, httpserver.WithTrustedProxies("not-a-cidr")); err == nil {
		t.Fatal("expected error for invalid trusted proxy")
	}
}

func TestBodyLimit(t *testing.T) {
	srv := newTestServer(t, httpserver.WithBodyLimit(8))
	srv.Engine().POST("/x", func(c *gin.Context) {
		if _, err := io.ReadAll(c.Request.Body); err != nil {
			c.Status(http.StatusRequestEntityTooLarge)
			return
		}
		c.Status(http.StatusOK)
	})

	// Body 16 byte > giới hạn 8 → handler đọc lỗi → 413.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("0123456789ABCDEF"))
	srv.Engine().ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("over-limit status = %d, want 413", rec.Code)
	}

	// Body 4 byte < giới hạn → 200.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("0123"))
	srv.Engine().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("under-limit status = %d, want 200", rec.Code)
	}
}
