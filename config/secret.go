package config

import (
	"fmt"
	"os"
	"strings"
)

func ResolveSecret(v string) (string, error) {
	const prefix = "file:"
	if !strings.HasPrefix(v, prefix) {
		return v, nil
	}
	path := strings.TrimPrefix(v, prefix)
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("config: read secret file %q: %w", path, err)
	}
	return strings.TrimRight(string(b), "\r\n"), nil
}

func ResolveSecretOr(v string) string {
	out, err := ResolveSecret(v)
	if err != nil {
		return v
	}
	return out
}

const redacted = "***"
