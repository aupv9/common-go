package tlsconfig_test

import (
	"crypto/tls"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/aupv9/common-go/tlsconfig"
)

func TestClientBuildDisabled(t *testing.T) {
	cfg, err := tlsconfig.ClientConfig{}.Build()
	if cfg != nil || err != nil {
		t.Fatalf("disabled Build = %v, %v; want nil, nil", cfg, err)
	}
}

func TestClientBuildOptions(t *testing.T) {
	certFile, keyFile := writeCertPair(t)
	badCA := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(badCA, []byte("not a cert"), 0o600); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name    string
		cfg     tlsconfig.ClientConfig
		wantErr bool
		check   func(t *testing.T, c *tls.Config)
	}{
		{
			name: "system roots",
			cfg:  tlsconfig.ClientConfig{Enabled: true, ServerName: "kafka.internal"},
			check: func(t *testing.T, c *tls.Config) {
				if c.RootCAs != nil || c.MinVersion != tls.VersionTLS12 || c.ServerName != "kafka.internal" {
					t.Errorf("config = %+v", c)
				}
			},
		},
		{
			name: "custom CA and mTLS pair",
			cfg:  tlsconfig.ClientConfig{Enabled: true, CAFile: certFile, CertFile: certFile, KeyFile: keyFile},
			check: func(t *testing.T, c *tls.Config) {
				if c.RootCAs == nil || len(c.Certificates) != 1 {
					t.Errorf("RootCAs set = %v, certs = %d", c.RootCAs != nil, len(c.Certificates))
				}
			},
		},
		{name: "missing CA file", cfg: tlsconfig.ClientConfig{Enabled: true, CAFile: "/nope/ca.pem"}, wantErr: true},
		{name: "CA without certs", cfg: tlsconfig.ClientConfig{Enabled: true, CAFile: badCA}, wantErr: true},
		{name: "cert without key", cfg: tlsconfig.ClientConfig{Enabled: true, CertFile: certFile}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := tt.cfg.Build()
			if (err != nil) != tt.wantErr {
				t.Fatalf("Build err = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.check != nil {
				tt.check(t, c)
			}
		})
	}
}

// TestClientHandshakeWithCustomCA: CAFile là CA của server → handshake thành
// công; không có CA → bị từ chối vì unknown authority.
func TestClientHandshakeWithCustomCA(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()

	caFile := filepath.Join(t.TempDir(), "ca.pem")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	addr := srv.Listener.Addr().String()

	withCA, err := tlsconfig.ClientConfig{Enabled: true, CAFile: caFile}.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	conn, err := tls.Dial("tcp", addr, withCA)
	if err != nil {
		t.Fatalf("handshake with custom CA: %v", err)
	}
	_ = conn.Close()

	systemOnly, _ := tlsconfig.ClientConfig{Enabled: true}.Build()
	if conn, err := tls.Dial("tcp", addr, systemOnly); err == nil {
		_ = conn.Close()
		t.Fatal("handshake succeeded without trusting the server CA")
	}
}
