package logger

import (
	"log/slog"

	"go.uber.org/fx"

	"github.com/aupv9/common-go/config"
)

var Module = fx.Module("logger",
	fx.Provide(newFromConfig),
	fx.Invoke(setDefault),
)

func newFromConfig(cfg *config.AppConfig) (*slog.Logger, *LevelControl) {
	return NewWithControl(Config{
		Level:   cfg.Log.Level,
		Format:  Format(cfg.Log.Format),
		Service: cfg.App.Name,
	})
}

func setDefault(l *slog.Logger) {
	slog.SetDefault(l)
}
