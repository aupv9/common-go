package config_test

import (
	"testing"
	"time"

	"github.com/aupv9/common-go/config"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("APP_CONFIG_FILE", "") // tránh đọc file ngoài ý muốn
	cfg, err := config.Load[config.AppConfig]()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.App.Name != "service" || cfg.Server.Port != 8080 || cfg.Log.Level != "info" {
		t.Fatalf("defaults sai: %+v", cfg)
	}
}

func TestEnvOverride(t *testing.T) {
	t.Setenv("APP_APP__NAME", "orders")
	t.Setenv("APP_SERVER__PORT", "9090")
	t.Setenv("APP_LOG__LEVEL", "debug")

	cfg, err := config.Load[config.AppConfig]()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.App.Name != "orders" {
		t.Errorf("App.Name = %q, want orders", cfg.App.Name)
	}
	if cfg.Server.Port != 9090 {
		t.Errorf("Server.Port = %d, want 9090", cfg.Server.Port)
	}
	if cfg.Log.Level != "debug" {
		t.Errorf("Log.Level = %q, want debug", cfg.Log.Level)
	}
}

func TestSplitList(t *testing.T) {
	tests := []struct {
		name string
		in   []string
		want []string
	}{
		{name: "nil", in: nil, want: nil},
		{name: "yaml list", in: []string{"10.0.0.0/8", "127.0.0.1"}, want: []string{"10.0.0.0/8", "127.0.0.1"}},
		{name: "env csv", in: []string{"10.0.0.0/8, 127.0.0.1"}, want: []string{"10.0.0.0/8", "127.0.0.1"}},
		{name: "empty parts dropped", in: []string{" , a,,b ", ""}, want: []string{"a", "b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := config.SplitList(tt.in)
			if len(got) != len(tt.want) {
				t.Fatalf("SplitList(%q) = %q, want %q", tt.in, got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("SplitList(%q) = %q, want %q", tt.in, got, tt.want)
				}
			}
		})
	}
}

// TestEnvListIsCSV: env của field []string đi vào config dưới dạng một chuỗi;
// SplitList tách lại thành list.
func TestEnvListIsCSV(t *testing.T) {
	t.Setenv("APP_SERVER__TRUSTED_PROXIES", "10.0.0.0/8,172.16.0.0/12")
	cfg, err := config.Load[config.AppConfig]()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	got := config.SplitList(cfg.Server.TrustedProxies)
	if len(got) != 2 || got[0] != "10.0.0.0/8" || got[1] != "172.16.0.0/12" {
		t.Errorf("trusted proxies = %q", got)
	}
}

// TestEnvHealthAndCacheKeys: các key mới (drain, Redis ACL/TLS/Sentinel/cluster,
// độ trễ retry-topic) map đúng từ env.
func TestEnvHealthAndCacheKeys(t *testing.T) {
	t.Setenv("APP_CONFIG_FILE", "")
	t.Setenv("APP_HEALTH__DRAIN_DELAY", "7s")
	t.Setenv("APP_EVENTBUS__ASYNC_RETRY_DELAY", "30s")
	t.Setenv("APP_CACHE__USERNAME", "app")
	t.Setenv("APP_CACHE__MASTER_NAME", "mymaster")
	t.Setenv("APP_CACHE__SENTINEL_PASSWORD", "file:/run/secrets/sentinel")
	t.Setenv("APP_CACHE__CLUSTER_MODE", "true")
	t.Setenv("APP_CACHE__TLS__ENABLED", "true")
	cfg, err := config.Load[config.AppConfig]()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	c := cfg.Cache
	if cfg.Health.DrainDelay != 7*time.Second || c.Username != "app" || c.MasterName != "mymaster" ||
		c.SentinelPassword != "file:/run/secrets/sentinel" || !c.ClusterMode || !c.TLS.Enabled {
		t.Errorf("health = %+v, cache = %+v", cfg.Health, c)
	}
	if cfg.EventBus.AsyncRetryDelay != 30*time.Second {
		t.Errorf("eventbus.async_retry_delay = %v, want 30s", cfg.EventBus.AsyncRetryDelay)
	}
}

func TestValidationFails(t *testing.T) {
	t.Setenv("APP_LOG__LEVEL", "verbose") // không thuộc oneof
	if _, err := config.Load[config.AppConfig](); err == nil {
		t.Fatal("mong đợi lỗi validation cho log.level không hợp lệ")
	}
}
