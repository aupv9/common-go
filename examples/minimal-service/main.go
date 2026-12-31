package main

import (
	"go.uber.org/fx"

	"github.com/aupv9/common-go/examples/minimal-service/internal"
	"github.com/aupv9/common-go/examples/minimal-service/internal/handler"
	"github.com/aupv9/common-go/foundation"
)

func main() {
	fx.New(
		foundation.Core(),
		foundation.WithHTTP(),

		fx.Provide(handler.New),
		fx.Invoke(internal.Register),
	).Run()
}
