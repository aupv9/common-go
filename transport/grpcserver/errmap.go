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

// codeByKind map errors.Kind sang gRPC code. Mapping đặt ở đây (không trong
// package errors) để giữ errors là package lá chỉ phụ thuộc stdlib.
var codeByKind = map[apperrors.Kind]codes.Code{
	apperrors.KindInvalid:      codes.InvalidArgument,
	apperrors.KindNotFound:     codes.NotFound,
	apperrors.KindUnauthorized: codes.Unauthenticated,
	apperrors.KindForbidden:    codes.PermissionDenied,
	apperrors.KindConflict:     codes.Aborted,
	apperrors.KindUnavailable:  codes.Unavailable,
	apperrors.KindInternal:     codes.Internal,
}

// kindByCode là chiều ngược (phía client): mọi code gRPC → Kind gần nhất. Bảy
// code ở codeByKind map ngược về đúng Kind ban đầu; code không có ở đây →
// KindInternal.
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

// toStatus chuyển một error bất kỳ sang *status.Status, theo thứ tự ưu tiên:
//
//  1. AppError (ở bất kỳ đâu trong chuỗi lỗi): code theo Kind, message là
//     Message; Code và Metadata đi kèm dưới dạng chi tiết errdetails.ErrorInfo
//     (Reason = Code, Domain = domain) — giống error body của HTTP;
//  2. lỗi đã là gRPC status (vd trả từ tầng dưới): giữ nguyên status gốc;
//  3. context.Canceled / DeadlineExceeded: Canceled / DeadlineExceeded;
//  4. còn lại: Internal với message chung (không lộ chi tiết nội bộ).
//
// Trả nil nếu err nil.
func toStatus(err error, domain string) *status.Status {
	if err == nil {
		return nil
	}
	// AppError xét trước: nếu kiểm status trước, một AppError bọc lỗi gRPC của
	// tầng dưới (Cause) sẽ bị thay bằng status của tầng dưới, kèm message là
	// err.Error() của cả chuỗi — làm lộ chi tiết nội bộ ra client.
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

// appErrorStatus dựng status cho một AppError, đính ErrorInfo mang Code và
// Metadata.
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

// stringifyMetadata đổi Metadata (map[string]any) sang map[string]string mà
// ErrorInfo yêu cầu: chuỗi giữ nguyên, kiểu khác mã hoá JSON (lỗi mã hoá thì
// dùng fmt). Phía client nhận lại toàn bộ dưới dạng chuỗi.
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

// codeFor trả gRPC code tương ứng error (dùng để log).
func codeFor(err error) codes.Code {
	if err == nil {
		return codes.OK
	}
	return toStatus(err, "").Code()
}

// ErrorFromStatus chuyển lỗi nhận được từ một lời gọi gRPC (phía client) về
// *errors.AppError, để service gọi sang service khác vẫn dùng một error model:
//
//	_, err := client.GetOrder(ctx, req)
//	if ae := grpcserver.ErrorFromStatus(err); ae != nil && ae.Code == "ORDER_NOT_FOUND" { ... }
//
// Kind suy từ gRPC code; Code và Metadata lấy từ ErrorInfo nếu server gửi kèm
// (server dùng package này luôn gửi). Không có ErrorInfo thì Code là tên code
// gRPC dạng UPPER_SNAKE (vd "NOT_FOUND"). Metadata nhận về luôn là chuỗi. Cause
// giữ lỗi gốc. Trả nil nếu err nil.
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

// upperSnake đổi tên code gRPC dạng CamelCase sang UPPER_SNAKE
// ("InvalidArgument" → "INVALID_ARGUMENT", "OK" → "OK").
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
