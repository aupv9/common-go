package httpserver_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/fx"

	"github.com/aupv9/common-go/config"
	"github.com/aupv9/common-go/health"
	"github.com/aupv9/common-go/logger"
	"github.com/aupv9/common-go/transport/httpserver"
)

// startModule dựng httpserver.Module qua fx với cổng động (cfg có thể chỉnh qua
// mutate), chờ server sẵn sàng và trả base URL. Shutdown qua t.Cleanup.
func startModule(t *testing.T, mutate func(*config.AppConfig), opts []httpserver.Option, extra ...fx.Option) string {
	t.Helper()
	port := freePort(t)
	cfg := config.DefaultAppConfig()
	cfg.App.Name = "test"
	cfg.App.Env = "local"
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.Port = port
	if mutate != nil {
		mutate(cfg)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	_, lvl := logger.NewWithControl(logger.Config{Level: "info", Writer: io.Discard})

	all := []fx.Option{
		fx.Supply(cfg, log, lvl),
		fx.Provide(func() *health.Registry { return health.NewRegistry("test", "local") }),
		httpserver.Module(opts...),
		fx.NopLogger,
	}
	app := fx.New(append(all, extra...)...)

	startCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := app.Start(startCtx); err != nil {
		t.Fatalf("fx start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = app.Stop(stopCtx)
	})

	waitHTTP(t, "127.0.0.1:"+itoa(port))
	return "http://127.0.0.1:" + itoa(port)
}

func getStatus(t *testing.T, url string) int {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// TestModuleBoots kiểm health endpoint hoạt động và shutdown sạch — bao phủ
// run/mountRoutes/setupResponseMeta/optionsFromConfig.
func TestModuleBoots(t *testing.T) {
	base := startModule(t, nil, nil)
	for _, path := range []string{"/healthz", "/readyz", "/info"} {
		if got := getStatus(t, base+path); got != http.StatusOK {
			t.Errorf("GET %s status = %d, want 200", path, got)
		}
	}
}

// TestModuleAdminDisabledByDefault: không guard, không WithInsecureAdmin → /admin
// không được mount (deny-by-default), kể cả PUT đổi log level.
func TestModuleAdminDisabledByDefault(t *testing.T) {
	base := startModule(t, nil, nil)
	if got := getStatus(t, base+"/admin/loglevel"); got != http.StatusNotFound {
		t.Errorf("GET /admin/loglevel status = %d, want 404", got)
	}

	req, _ := http.NewRequest(http.MethodPut, base+"/admin/loglevel?level=debug", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("PUT: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("PUT /admin/loglevel status = %d, want 404", resp.StatusCode)
	}
}

func TestModuleAdminWithGuard(t *testing.T) {
	deny := func(c *gin.Context) { c.AbortWithStatus(http.StatusForbidden) }
	base := startModule(t, nil, []httpserver.Option{httpserver.WithAdminGuard(deny)})
	if got := getStatus(t, base+"/admin/loglevel"); got != http.StatusForbidden {
		t.Errorf("guarded /admin/loglevel status = %d, want 403", got)
	}

	allow := func(c *gin.Context) { c.Next() }
	base = startModule(t, nil, []httpserver.Option{httpserver.WithAdminGuard(allow)})
	if got := getStatus(t, base+"/admin/loglevel"); got != http.StatusOK {
		t.Errorf("guard allow /admin/loglevel status = %d, want 200", got)
	}
}

func TestModuleAdminInsecureOptIn(t *testing.T) {
	base := startModule(t, nil, []httpserver.Option{httpserver.WithInsecureAdmin()})
	if got := getStatus(t, base+"/admin/loglevel"); got != http.StatusOK {
		t.Errorf("insecure /admin/loglevel status = %d, want 200", got)
	}
}

// TestModuleTrustedProxiesFromConfig: server.trusted_proxies dạng CSV (như khi
// đi từ env) được tách và áp dụng — request từ 127.0.0.1 (proxy tin cậy) thì
// ClientIP lấy từ X-Forwarded-For.
func TestModuleTrustedProxiesFromConfig(t *testing.T) {
	base := startModule(t,
		func(c *config.AppConfig) { c.Server.TrustedProxies = []string{"10.0.0.0/8, 127.0.0.1"} },
		nil,
		fx.Invoke(func(e *gin.Engine) {
			e.GET("/ip", func(c *gin.Context) { c.String(http.StatusOK, c.ClientIP()) })
		}),
	)

	req, _ := http.NewRequest(http.MethodGet, base+"/ip", nil)
	req.Header.Set("X-Forwarded-For", "203.0.113.7")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /ip: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "203.0.113.7" {
		t.Errorf("ClientIP = %q, want 203.0.113.7", body)
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	pos := len(b)
	for i > 0 {
		pos--
		b[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(b[pos:])
}
