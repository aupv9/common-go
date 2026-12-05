package cache

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aupv9/common-go/config"
)

// TestConfigFromApp: map đủ ACL/Sentinel/TLS/cluster mode, tách Addrs dạng CSV
// từ env và đọc mật khẩu từ file:.
func TestConfigFromApp(t *testing.T) {
	dir := t.TempDir()
	pw := filepath.Join(dir, "sentinel-pw")
	if err := os.WriteFile(pw, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultAppConfig()
	cfg.Cache.Addrs = []string{"s1:26379, s2:26379"} // như env APP_CACHE__ADDRS
	cfg.Cache.Username = "app"
	cfg.Cache.Password = "pw"
	cfg.Cache.MasterName = "mymaster"
	cfg.Cache.SentinelUsername = "sentinel"
	cfg.Cache.SentinelPassword = "file:" + pw
	cfg.Cache.ClusterMode = true
	cfg.Cache.TLS.Enabled = true
	cfg.Cache.TLS.ServerName = "redis.internal"

	c, err := configFromApp(cfg)
	if err != nil {
		t.Fatalf("configFromApp: %v", err)
	}
	if strings.Join(c.Addrs, "|") != "s1:26379|s2:26379" {
		t.Errorf("Addrs = %q", c.Addrs)
	}
	if c.Username != "app" || c.Password != "pw" || c.MasterName != "mymaster" ||
		c.SentinelUsername != "sentinel" || c.SentinelPassword != "s3cret" || !c.ClusterMode {
		t.Errorf("config = %+v", c)
	}
	if c.TLS == nil || c.TLS.ServerName != "redis.internal" {
		t.Errorf("TLS = %+v", c.TLS)
	}

	cfg.Cache.TLS = config.ClientTLSSection{}
	if c, _ := configFromApp(cfg); c.TLS != nil {
		t.Error("TLS should be nil when disabled")
	}
	cfg.Cache.TLS = config.ClientTLSSection{Enabled: true, CertFile: "only-cert.pem"}
	if _, err := configFromApp(cfg); err == nil {
		t.Error("invalid TLS config should fail startup")
	}
}
