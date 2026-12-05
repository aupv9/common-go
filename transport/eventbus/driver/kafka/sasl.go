package kafka

import (
	"fmt"
	"strings"

	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"
)

// SASLConfig cấu hình xác thực SASL tới broker.
type SASLConfig struct {
	// Mechanism: "plain" | "scram-sha-256" | "scram-sha-512" (không phân biệt hoa
	// thường). Rỗng = không xác thực.
	Mechanism string
	Username  string
	Password  string
}

// NewSASLMechanism dựng sasl.Mechanism cho Config.SASL; trả (nil, nil) khi
// Mechanism rỗng. PLAIN gửi mật khẩu nguyên văn nên chỉ dùng cùng TLS. Cơ chế
// khác (vd AWS MSK IAM) → tự dựng sasl.Mechanism rồi gán thẳng vào Config.SASL.
func NewSASLMechanism(c SASLConfig) (sasl.Mechanism, error) {
	mech := strings.ToLower(strings.TrimSpace(c.Mechanism))
	if mech == "" {
		return nil, nil
	}
	if c.Username == "" {
		return nil, fmt.Errorf("kafka: SASL %s requires a username", mech)
	}
	switch mech {
	case "plain":
		return plain.Mechanism{Username: c.Username, Password: c.Password}, nil
	case "scram-sha-256":
		return scramMechanism(scram.SHA256, c)
	case "scram-sha-512":
		return scramMechanism(scram.SHA512, c)
	default:
		return nil, fmt.Errorf("kafka: unsupported SASL mechanism %q (want plain, scram-sha-256 or scram-sha-512)", c.Mechanism)
	}
}

func scramMechanism(algo scram.Algorithm, c SASLConfig) (sasl.Mechanism, error) {
	m, err := scram.Mechanism(algo, c.Username, c.Password)
	if err != nil {
		return nil, fmt.Errorf("kafka: SASL %s: %w", algo.Name(), err)
	}
	return m, nil
}
