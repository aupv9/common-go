package config

import (
	"fmt"
	"strings"

	"github.com/go-playground/validator/v10"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/providers/structs"
	"github.com/knadh/koanf/v2"
)

var validate = validator.New()

func Load[T any](opts ...Option) (*T, error) {
	c := defaultOptions()
	for _, o := range opts {
		o(&c)
	}

	k := koanf.New(c.delim)

	if c.defaults != nil {
		if err := k.Load(structs.Provider(c.defaults, c.structTag), nil); err != nil {
			return nil, fmt.Errorf("config: load defaults: %w", err)
		}
	}

	if c.filePath != "" {
		if err := k.Load(file.Provider(c.filePath), yaml.Parser()); err != nil {
			if !c.fileOptional {
				return nil, fmt.Errorf("config: load file %q: %w", c.filePath, err)
			}
		}
	}

	prefix := c.envPrefix
	delim := c.delim
	envCb := func(key string) string {
		key = strings.TrimPrefix(key, prefix)
		key = strings.ToLower(key)
		return strings.ReplaceAll(key, "__", delim)
	}
	if err := k.Load(env.Provider(prefix, delim, envCb), nil); err != nil {
		return nil, fmt.Errorf("config: load env: %w", err)
	}

	var out T
	if err := k.UnmarshalWithConf("", &out, koanf.UnmarshalConf{Tag: c.structTag}); err != nil {
		return nil, fmt.Errorf("config: unmarshal: %w", err)
	}

	if err := validate.Struct(&out); err != nil {
		return nil, fmt.Errorf("config: validation failed: %w", err)
	}

	return &out, nil
}
