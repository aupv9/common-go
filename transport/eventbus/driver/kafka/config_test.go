package kafka

import (
	"crypto/tls"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"go.uber.org/fx"

	"github.com/aupv9/common-go/config"
	"github.com/aupv9/common-go/health"
)

func TestNewSASLMechanism(t *testing.T) {
	tests := []struct {
		name     string
		cfg      SASLConfig
		wantName string
		wantErr  bool
	}{
		{name: "disabled", cfg: SASLConfig{}},
		{name: "plain", cfg: SASLConfig{Mechanism: "PLAIN", Username: "u", Password: "p"}, wantName: "PLAIN"},
		{name: "scram-sha-256", cfg: SASLConfig{Mechanism: "scram-sha-256", Username: "u", Password: "p"}, wantName: "SCRAM-SHA-256"},
		{name: "scram-sha-512", cfg: SASLConfig{Mechanism: "scram-sha-512", Username: "u", Password: "p"}, wantName: "SCRAM-SHA-512"},
		{name: "missing username", cfg: SASLConfig{Mechanism: "plain"}, wantErr: true},
		{name: "unknown mechanism", cfg: SASLConfig{Mechanism: "gssapi", Username: "u"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, err := NewSASLMechanism(tt.cfg)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.wantName == "" {
				if m != nil {
					t.Errorf("mechanism = %v, want nil", m.Name())
				}
				return
			}
			if m == nil || m.Name() != tt.wantName {
				t.Errorf("mechanism = %v, want %s", m, tt.wantName)
			}
		})
	}
}

// TestPublisherWriterSettings: BatchTimeout mặc định 10ms kể cả khi Config không
// dựng từ DefaultConfig (kafka-go mặc định 1s → Publish chậm ~1s/message); TLS và
// SASL đi qua Transport.
func TestPublisherWriterSettings(t *testing.T) {
	if got := NewPublisher(Config{Brokers: []string{"b:9092"}}).writer.BatchTimeout; got != defaultBatchTimeout {
		t.Errorf("zero-config BatchTimeout = %v, want %v", got, defaultBatchTimeout)
	}
	if got := NewPublisher(DefaultConfig()).writer.BatchTimeout; got != defaultBatchTimeout {
		t.Errorf("default BatchTimeout = %v, want %v", got, defaultBatchTimeout)
	}

	mech, _ := NewSASLMechanism(SASLConfig{Mechanism: "plain", Username: "u", Password: "p"})
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	w := NewPublisher(Config{Brokers: []string{"b:9092"}, BatchTimeout: 50 * time.Millisecond, TLS: tlsCfg, SASL: mech}).writer
	if w.BatchTimeout != 50*time.Millisecond {
		t.Errorf("custom BatchTimeout = %v", w.BatchTimeout)
	}
	tr, ok := w.Transport.(*kafkago.Transport)
	if !ok || tr.TLS != tlsCfg || tr.SASL != mech || tr.DialTimeout != defaultDialTimeout {
		t.Errorf("transport = %+v", w.Transport)
	}
}

func TestReaderConfigCarriesSecurityAndTimeouts(t *testing.T) {
	mech, _ := NewSASLMechanism(SASLConfig{Mechanism: "scram-sha-512", Username: "u", Password: "p"})
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	s := NewSubscriber(Config{
		Brokers:        []string{"b:9092"},
		DialTimeout:    3 * time.Second,
		ReadTimeout:    7 * time.Second,
		CommitInterval: time.Second,
		TLS:            tlsCfg,
		SASL:           mech,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	rc := s.readerConfig("orders", "billing")
	if rc.Dialer == nil || rc.Dialer.TLS != tlsCfg || rc.Dialer.SASLMechanism != mech || rc.Dialer.Timeout != 3*time.Second {
		t.Errorf("dialer = %+v", rc.Dialer)
	}
	if rc.CommitInterval != time.Second || rc.ReadBatchTimeout != 7*time.Second {
		t.Errorf("CommitInterval = %v, ReadBatchTimeout = %v", rc.CommitInterval, rc.ReadBatchTimeout)
	}
	if rc.ErrorLogger == nil {
		t.Error("ErrorLogger must be set so kafka-go internal errors are logged")
	}
}

func TestConfigFromApp(t *testing.T) {
	secret := filepath.Join(t.TempDir(), "sasl-password")
	if err := os.WriteFile(secret, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := config.DefaultAppConfig()
	cfg.EventBus.Brokers = []string{"k1:9093,k2:9093"} // như khi đi từ env CSV
	cfg.EventBus.BatchTimeout = 20 * time.Millisecond
	cfg.EventBus.CommitInterval = time.Second
	cfg.EventBus.AsyncRetryDelay = 30 * time.Second
	cfg.EventBus.TLS.Enabled = true
	cfg.EventBus.SASL = config.SASLSection{Mechanism: "scram-sha-512", Username: "svc", Password: "file:" + secret}

	kc, err := configFromApp(cfg)
	if err != nil {
		t.Fatalf("configFromApp: %v", err)
	}
	if len(kc.Brokers) != 2 || kc.Brokers[0] != "k1:9093" || kc.Brokers[1] != "k2:9093" {
		t.Errorf("brokers = %q", kc.Brokers)
	}
	if kc.BatchTimeout != 20*time.Millisecond || kc.CommitInterval != time.Second {
		t.Errorf("BatchTimeout = %v, CommitInterval = %v", kc.BatchTimeout, kc.CommitInterval)
	}
	if kc.AsyncRetryDelay != 30*time.Second {
		t.Errorf("AsyncRetryDelay = %v, want 30s", kc.AsyncRetryDelay)
	}
	if def, _ := configFromApp(config.DefaultAppConfig()); def.AsyncRetryDelay != defaultAsyncRetryDelay {
		t.Errorf("default AsyncRetryDelay = %v, want %v", def.AsyncRetryDelay, defaultAsyncRetryDelay)
	}
	if kc.TLS == nil || kc.SASL == nil || kc.SASL.Name() != "SCRAM-SHA-512" {
		t.Errorf("TLS set = %v, SASL = %v", kc.TLS != nil, kc.SASL)
	}

	bad := config.DefaultAppConfig()
	bad.EventBus.SASL = config.SASLSection{Mechanism: "kerberos", Username: "u"}
	if _, err := configFromApp(bad); err == nil {
		t.Error("unknown SASL mechanism should fail")
	}
	bad = config.DefaultAppConfig()
	bad.EventBus.TLS = config.ClientTLSSection{Enabled: true, CAFile: "/nope/ca.pem"}
	if _, err := configFromApp(bad); err == nil {
		t.Error("missing CA file should fail")
	}
}

// TestModuleRegistersHealthChecker: Module đăng ký checker "eventbus" vào
// readiness — broker không tới được → /readyz 503 với eventbus down.
func TestModuleRegistersHealthChecker(t *testing.T) {
	cfg := config.DefaultAppConfig()
	cfg.EventBus.Brokers = []string{"127.0.0.1:1"}
	reg := health.NewRegistry("test", "local")

	app := fx.New(
		fx.Supply(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), reg),
		Module(),
		fx.NopLogger,
	)
	if err := app.Err(); err != nil {
		t.Fatalf("fx: %v", err)
	}

	rec := httptest.NewRecorder()
	reg.ReadinessHandler()(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	var body struct {
		Checks map[string]struct{ Status string } `json:"checks"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	if rec.Code != http.StatusServiceUnavailable || body.Checks["eventbus"].Status != "down" {
		t.Errorf("readyz = %d %s; want 503 with eventbus down", rec.Code, rec.Body.String())
	}
}
