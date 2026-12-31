package middleware

import (
	"crypto/rand"
	"encoding/hex"
	"log/slog"

	"github.com/gin-gonic/gin"

	"github.com/aupv9/common-go/logger"
)

const HeaderRequestID = "X-Request-ID"

const ginRequestIDKey = "request_id"

func ContextLogger(base *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx := logger.IntoContext(c.Request.Context(), base)
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}

func RequestID() gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.GetHeader(HeaderRequestID)
		if id == "" {
			id = newID()
		}

		ctx := logger.WithRequestID(c.Request.Context(), id)
		c.Request = c.Request.WithContext(ctx)
		c.Set(ginRequestIDKey, id)
		c.Header(HeaderRequestID, id)

		c.Next()
	}
}

func RequestIDFromGin(c *gin.Context) string {
	if v, ok := c.Get(ginRequestIDKey); ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "req-unknown"
	}
	return hex.EncodeToString(b[:])
}
