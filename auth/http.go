package auth

import (
	"github.com/gin-gonic/gin"

	apperrors "github.com/aupv9/common-go/errors"
	"github.com/aupv9/common-go/response"
)

func Middleware(v Verifier, skipPaths ...string) gin.HandlerFunc {
	skip := make(map[string]struct{}, len(skipPaths))
	for _, p := range skipPaths {
		skip[p] = struct{}{}
	}

	return func(c *gin.Context) {
		if _, ok := skip[c.Request.URL.Path]; ok {
			c.Next()
			return
		}

		token := bearerToken(c.GetHeader("Authorization"))
		p, err := v.Verify(c.Request.Context(), token)
		if err != nil {
			c.Abort()
			response.Error(c.Writer, c.Request, err)
			return
		}

		ctx := IntoContext(c.Request.Context(), p)
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}

func RequireScopes(scopes ...string) gin.HandlerFunc {
	return func(c *gin.Context) {
		p, ok := FromContext(c.Request.Context())
		if !ok {
			c.Abort()
			response.Error(c.Writer, c.Request, apperrors.Unauthorized("UNAUTHENTICATED", "authentication required"))
			return
		}
		for _, s := range scopes {
			if !p.HasScope(s) {
				c.Abort()
				response.Error(c.Writer, c.Request,
					apperrors.Forbidden("FORBIDDEN", "insufficient scope").WithMetadata("required_scope", s))
				return
			}
		}
		c.Next()
	}
}
