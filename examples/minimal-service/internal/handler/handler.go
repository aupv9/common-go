package handler

import (
	"log/slog"

	"github.com/gin-gonic/gin"

	"github.com/aupv9/common-go/response"
)

type Handler struct {
	log *slog.Logger
}

func New(log *slog.Logger) *Handler {
	return &Handler{log: log}
}

func (h *Handler) Ping(c *gin.Context) {
	h.log.InfoContext(c.Request.Context(), "ping called")
	response.OK(c.Writer, c.Request, gin.H{"message": "pong"})
}
