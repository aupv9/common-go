package auth

import (
	"go.uber.org/fx"

	"github.com/aupv9/common-go/config"
)

var Module = fx.Module("auth",
	fx.Provide(newVerifierFromConfig),
)

func newVerifierFromConfig(cfg *config.AppConfig) (Verifier, error) {
	a := cfg.Auth
	return NewJWTVerifier(JWTConfig{
		Algorithm:       a.Algorithm,
		Secret:          config.ResolveSecretOr(a.Secret),
		PublicKeyPEM:    config.ResolveSecretOr(a.PublicKeyPEM),
		Issuer:          a.Issuer,
		Audience:        a.Audience,
		Audiences:       config.SplitList(a.Audiences),
		ScopeClaim:      a.ScopeClaim,
		Leeway:          a.Leeway,
		AllowMissingExp: a.AllowMissingExp,
	})
}
