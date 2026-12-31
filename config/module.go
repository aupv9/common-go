package config

import (
	"os"

	"go.uber.org/fx"
)

var Module = Provide()

func Provide(opts ...Option) fx.Option {
	return fx.Module("config",
		fx.Provide(func() (*AppConfig, error) {
			base := []Option{defaultFileOption()}
			return Load[AppConfig](append(base, opts...)...)
		}),
	)
}

func defaultFileOption() Option {
	path := os.Getenv("APP_CONFIG_FILE")
	if path == "" {
		path = "config.yaml"
	}
	return WithOptionalFile(path)
}
