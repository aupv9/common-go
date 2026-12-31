package grpcserver

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"strings"
	"unicode"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	apperrors "github.com/aupv9/common-go/errors"
)

var codeByKind = map[apperrors.Kind]codes.Code{
	apperrors.KindInvalid:      codes.InvalidArgument,
	apperrors.KindNotFound:     codes.NotFound,
	apperrors.KindUnauthorized: codes.Unauthenticated,
	apperrors.KindForbidden:    codes.PermissionDenied,
	apperrors.KindConflict:     codes.Aborted,
	apperrors.KindUnavailable:  codes.Unavailable,
	apperrors.KindInternal:     codes.Internal,
}

var kindByCode = map[codes.Code]apperrors.Kind{
	codes.InvalidArgument:    apperrors.KindInvalid,
	codes.OutOfRange:         apperrors.KindInvalid,
	codes.FailedPrecondition: apperrors.KindInvalid,
	codes.NotFound:           apperrors.KindNotFound,
	codes.Unauthenticated:    apperrors.KindUnauthorized,
	codes.PermissionDenied:   apperrors.KindForbidden,
	codes.Aborted:            apperrors.KindConflict,
	codes.AlreadyExists:      apperrors.KindConflict,
	codes.Unavailable:        apperrors.KindUnavailable,
	codes.ResourceExhausted:  apperrors.KindUnavailable,
	codes.DeadlineExceeded:   apperrors.KindUnavailable,
}

func toStatus(err error, domain string) *status.Status {
	if err == nil {
		return nil
	}
	if ae, ok := apperrors.As(err); ok {
		return appErrorStatus(ae, domain)
	}
	var gs interface{ GRPCStatus() *status.Status }
	if stderrors.As(err, &gs) {
		if s := gs.GRPCStatus(); s != nil && s.Code() != codes.Unknown {
			return s
		}
	}
	switch {
	case stderrors.Is(err, context.Canceled):
		return status.New(codes.Canceled, "request canceled")
	case stderrors.Is(err, context.DeadlineExceeded):
		return status.New(codes.DeadlineExceeded, "deadline exceeded")
	}
	return appErrorStatus(apperrors.From(err), domain)
}

func appErrorStatus(ae *apperrors.AppError, domain string) *status.Status {
	code, ok := codeByKind[ae.Kind]
	if !ok {
		code = codes.Internal
	}
	st := status.New(code, ae.Message)
	if ae.Code == "" && len(ae.Metadata) == 0 {
		return st
	}
	info := &errdetails.ErrorInfo{Reason: ae.Code, Domain: domain, Metadata: stringifyMetadata(ae.Metadata)}
	if withInfo, err := st.WithDetails(info); err == nil {
		return withInfo
	}
	return st
}

func stringifyMetadata(md map[string]any) map[string]string {
	if len(md) == 0 {
		return nil
	}
	out := make(map[string]string, len(md))
	for k, v := range md {
		switch x := v.(type) {
		case string:
			out[k] = x
		default:
			if b, err := json.Marshal(x); err == nil {
				out[k] = string(b)
			} else {
				out[k] = fmt.Sprint(x)
			}
		}
	}
	return out
}

func codeFor(err error) codes.Code {
	if err == nil {
		return codes.OK
	}
	return toStatus(err, "").Code()
}

func ErrorFromStatus(err error) *apperrors.AppError {
	if err == nil {
		return nil
	}
	st, _ := status.FromError(err)
	kind, ok := kindByCode[st.Code()]
	if !ok {
		kind = apperrors.KindInternal
	}
	ae := apperrors.Wrap(err, kind, upperSnake(st.Code().String()), st.Message())
	for _, d := range st.Details() {
		info, ok := d.(*errdetails.ErrorInfo)
		if !ok {
			continue
		}
		if info.GetReason() != "" {
			ae.Code = info.GetReason()
		}
		if md := info.GetMetadata(); len(md) > 0 {
			ae.Metadata = make(map[string]any, len(md))
			for k, v := range md {
				ae.Metadata[k] = v
			}
		}
		break
	}
	return ae
}

func upperSnake(s string) string {
	var b strings.Builder
	for i, r := range s {
		if i > 0 && unicode.IsUpper(r) && !unicode.IsUpper(rune(s[i-1])) {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToUpper(r))
	}
	return b.String()
}
