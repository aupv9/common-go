package tlsconfig

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
)

// ClientConfig cấu hình TLS phía client — khi service kết nối tới hệ thống khác
// (Kafka broker, Redis, API nội bộ...).
type ClientConfig struct {
	Enabled bool
	// CAFile: CA (PEM) để xác minh server. Rỗng = dùng CA hệ thống (đủ cho
	// dịch vụ managed dùng chứng chỉ công khai như Confluent Cloud, MSK).
	CAFile string
	// CertFile/KeyFile: client certificate cho mTLS (tuỳ chọn, phải đi cặp).
	CertFile string
	KeyFile  string
	// ServerName ghi đè hostname dùng cho SNI và kiểm tra chứng chỉ (rỗng = lấy
	// từ địa chỉ kết nối).
	ServerName string
	// InsecureSkipVerify bỏ qua xác minh chứng chỉ server. CHỈ dùng cho dev/test:
	// kết nối khi đó không chống được man-in-the-middle.
	InsecureSkipVerify bool
}

// Build trả *tls.Config dựng từ ClientConfig; trả (nil, nil) nếu không Enabled.
// MinVersion TLS 1.2.
func (c ClientConfig) Build() (*tls.Config, error) {
	if !c.Enabled {
		return nil, nil
	}
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ServerName:         c.ServerName,
		InsecureSkipVerify: c.InsecureSkipVerify, //nolint:gosec // opt-in tường minh, đã cảnh báo ở doc
	}

	if c.CAFile != "" {
		pem, err := os.ReadFile(c.CAFile)
		if err != nil {
			return nil, fmt.Errorf("tlsconfig: read CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("tlsconfig: no valid certs in CA %q", c.CAFile)
		}
		cfg.RootCAs = pool
	}

	switch {
	case c.CertFile != "" && c.KeyFile != "":
		cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("tlsconfig: load client key pair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	case c.CertFile != "" || c.KeyFile != "":
		return nil, fmt.Errorf("tlsconfig: client cert_file and key_file must be set together")
	}
	return cfg, nil
}
