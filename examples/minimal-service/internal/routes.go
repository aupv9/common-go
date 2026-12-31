package internal

import (
	"github.com/gin-gonic/gin"

	"github.com/aupv9/common-go/examples/minimal-service/internal/handler"
)

func Register(e *gin.Engine, h *handler.Handler) {
	v1 := e.Group("/api/v1")
	v1.GET("/ping", h.Ping)
}
