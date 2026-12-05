package httpserver_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"go.uber.org/fx"

	"github.com/aupv9/common-go/config"
	"github.com/aupv9/common-go/health"
	"github.com/aupv9/common-go/logger"
	"github.com/aupv9/common-go/transport/httpserver"
)

// TestShutdownDrainsBeforeStopping: khi app dừng, trong DrainDelay server VẪN
// phục vụ request (request tới muộn không bị từ chối) nhưng /readyz trả 503 để
// LB gỡ pod, và keep-alive bị tắt (Connection: close) để client chuyển sang pod
// khác; hết DrainDelay server mới dừng.
func TestShutdownDrainsBeforeStopping(t *testing.T) {
	const drain = 600 * time.Millisecond
	port := freePort(t)
	cfg := config.DefaultAppConfig()
	cfg.App.Name, cfg.App.Env = "test", "local"
	cfg.Server.Host, cfg.Server.Port = "127.0.0.1", port
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	_, lvl := logger.NewWithControl(logger.Config{Level: "info", Writer: io.Discard})
	reg := health.NewRegistry("test", "local", health.WithDrainDelay(drain))

	app := fx.New(fx.Supply(cfg, log, lvl, reg), httpserver.Module(), fx.NopLogger)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := app.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	base := "http://127.0.0.1:" + itoa(port)
	waitHTTP(t, "127.0.0.1:"+itoa(port))
	if got := getStatus(t, base+"/readyz"); got != http.StatusOK {
		t.Fatalf("readyz before stop = %d", got)
	}

	stopped := make(chan time.Duration, 1)
	start := time.Now()
	go func() {
		_ = app.Stop(ctx)
		stopped <- time.Since(start)
	}()
	select {
	case <-reg.Draining():
	case <-stopped:
		t.Fatal("app stopped without draining first")
	case <-time.After(3 * time.Second):
		t.Fatal("drain never started on stop")
	}

	if got := getStatus(t, base+"/readyz"); got != http.StatusServiceUnavailable {
		t.Errorf("readyz while draining = %d, want 503", got)
	}
	resp, err := http.Get(base + "/healthz")
	if err != nil {
		t.Fatalf("request while draining was rejected: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !resp.Close {
		t.Errorf("healthz while draining: status %d, Connection: close = %v; want 200 and close", resp.StatusCode, resp.Close)
	}

	if d := <-stopped; d < drain {
		t.Errorf("app stopped after %v, before the %v drain delay", d, drain)
	}
	if _, err := http.Get(base + "/healthz"); err == nil {
		t.Error("server still accepting connections after stop")
	}
}
