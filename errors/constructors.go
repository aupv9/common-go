package errors

import "fmt"

func New(kind Kind, code, msg string) *AppError {
	return &AppError{Kind: kind, Code: code, Message: msg}
}

func Wrap(cause error, kind Kind, code, msg string) *AppError {
	return &AppError{Kind: kind, Code: code, Message: msg, Cause: cause}
}

func Invalid(code, msg string) *AppError { return New(KindInvalid, code, msg) }

func Invalidf(code, format string, a ...any) *AppError {
	return New(KindInvalid, code, fmt.Sprintf(format, a...))
}

func NotFound(code, msg string) *AppError { return New(KindNotFound, code, msg) }

func NotFoundf(code, format string, a ...any) *AppError {
	return New(KindNotFound, code, fmt.Sprintf(format, a...))
}

func Unauthorized(code, msg string) *AppError { return New(KindUnauthorized, code, msg) }

func Forbidden(code, msg string) *AppError { return New(KindForbidden, code, msg) }

func Conflict(code, msg string) *AppError { return New(KindConflict, code, msg) }

func Unavailable(code, msg string) *AppError { return New(KindUnavailable, code, msg) }

func Internal(code, msg string) *AppError { return New(KindInternal, code, msg) }

func Internalf(code, format string, a ...any) *AppError {
	return New(KindInternal, code, fmt.Sprintf(format, a...))
}
