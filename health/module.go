package health

import (
	"go.uber.org/fx"

	"github.com/aupv9/common-go/config"
)

var Module = fx.Module("health",
	fx.Provide(newFromConfig),
)

func newFromConfig(cfg *config.AppConfig) *Registry {
	return NewRegistry(cfg.App.Name, cfg.App.Env, WithDrainDelay(cfg.Health.DrainDelay))
}
