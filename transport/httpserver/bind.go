package httpserver

import (
	"errors"

	"github.com/gin-gonic/gin"
	"github.com/go-playground/validator/v10"

	apperrors "github.com/aupv9/common-go/errors"
)

var validate = validator.New()

func BindJSON[T any](c *gin.Context) (*T, error) {
	var out T
	if err := c.ShouldBindJSON(&out); err != nil {
		return nil, apperrors.Invalid("INVALID_BODY", "invalid request body").
			WithMetadata("reason", err.Error())
	}
	if err := validate.Struct(&out); err != nil {
		return nil, validationError(err)
	}
	return &out, nil
}

func Validate(v any) error {
	if err := validate.Struct(v); err != nil {
		return validationError(err)
	}
	return nil
}

func validationError(err error) error {
	var ve validator.ValidationErrors
	if !errors.As(err, &ve) {
		return apperrors.Invalid("VALIDATION_FAILED", "validation failed").
			WithMetadata("reason", err.Error())
	}
	fields := make(map[string]any, len(ve))
	for _, fe := range ve {
		fields[fe.Field()] = fe.Tag()
	}
	return apperrors.Invalid("VALIDATION_FAILED", "validation failed").
		WithMetadata("fields", fields)
}
