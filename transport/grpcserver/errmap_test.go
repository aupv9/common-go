package grpcserver

import (
	"context"
	stderrors "errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	apperrors "github.com/aupv9/common-go/errors"
)

func TestToStatusByKind(t *testing.T) {
	cases := []struct {
		err  error
		want codes.Code
	}{
		{apperrors.Invalid("C", "m"), codes.InvalidArgument},
		{apperrors.NotFound("C", "m"), codes.NotFound},
		{apperrors.Unauthorized("C", "m"), codes.Unauthenticated},
		{apperrors.Forbidden("C", "m"), codes.PermissionDenied},
		{apperrors.Conflict("C", "m"), codes.Aborted},
		{apperrors.Unavailable("C", "m"), codes.Unavailable},
		{apperrors.Internal("C", "m"), codes.Internal},
		{stderrors.New("plain"), codes.Internal}, // non-AppError → Internal
		{context.Canceled, codes.Canceled},
		{fmt.Errorf("query: %w", context.DeadlineExceeded), codes.DeadlineExceeded},
	}
	for _, tc := range cases {
		if got := toStatus(tc.err, "svc").Code(); got != tc.want {
			t.Errorf("toStatus(%v).Code() = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestToStatusNil(t *testing.T) {
	if toStatus(nil, "svc") != nil {
		t.Error("toStatus(nil) should be nil")
	}
	if codeFor(nil) != codes.OK {
		t.Error("codeFor(nil) should be OK")
	}
}

func errorInfo(t *testing.T, st *status.Status) *errdetails.ErrorInfo {
	t.Helper()
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			return info
		}
	}
	return nil
}

// TestToStatusCarriesCodeAndMetadata: Code và Metadata của AppError đi kèm
// status (ErrorInfo), như error body của HTTP — trước đây bị bỏ.
func TestToStatusCarriesCodeAndMetadata(t *testing.T) {
	err := apperrors.NotFound("ORDER_NOT_FOUND", "order not found").
		WithMetadata("order_id", "o-1").
		WithMetadata("attempt", 3).
		WithMetadata("tags", []string{"a", "b"})

	st := toStatus(err, "orders")
	if st.Code() != codes.NotFound || st.Message() != "order not found" {
		t.Fatalf("status = %v %q", st.Code(), st.Message())
	}
	info := errorInfo(t, st)
	if info == nil {
		t.Fatal("no ErrorInfo detail")
	}
	if info.GetReason() != "ORDER_NOT_FOUND" || info.GetDomain() != "orders" {
		t.Errorf("reason = %q, domain = %q", info.GetReason(), info.GetDomain())
	}
	want := map[string]string{"order_id": "o-1", "attempt": "3", "tags": `["a","b"]`}
	for k, v := range want {
		if info.GetMetadata()[k] != v {
			t.Errorf("metadata[%q] = %q, want %q", k, info.GetMetadata()[k], v)
		}
	}
}

// TestToStatusPrefersAppErrorOverWrappedStatus: AppError bọc lỗi gRPC của tầng
// dưới → map theo AppError; không trả status tầng dưới và không lộ chuỗi lỗi nội
// bộ ra client.
func TestToStatusPrefersAppErrorOverWrappedStatus(t *testing.T) {
	downstream := status.Error(codes.NotFound, "row 42 missing in table users_internal")
	err := apperrors.Wrap(downstream, apperrors.KindUnavailable, "PROFILE_UNAVAILABLE", "profile service unavailable")

	st := toStatus(err, "svc")
	if st.Code() != codes.Unavailable || st.Message() != "profile service unavailable" {
		t.Fatalf("status = %v %q; want Unavailable with the AppError message", st.Code(), st.Message())
	}
	if info := errorInfo(t, st); info == nil || info.GetReason() != "PROFILE_UNAVAILABLE" {
		t.Errorf("ErrorInfo = %v", info)
	}
}

// TestToStatusKeepsDownstreamStatus: status trả thẳng (hoặc được wrap bằng
// fmt.Errorf) được giữ nguyên — kể cả message gốc, không kèm phần wrap nội bộ.
func TestToStatusKeepsDownstreamStatus(t *testing.T) {
	plain := status.Error(codes.ResourceExhausted, "quota exceeded")
	wrapped := fmt.Errorf("call billing for tenant secret-tenant: %w", plain)
	for _, err := range []error{plain, wrapped} {
		st := toStatus(err, "svc")
		if st.Code() != codes.ResourceExhausted || st.Message() != "quota exceeded" {
			t.Errorf("toStatus(%v) = %v %q", err, st.Code(), st.Message())
		}
	}
}

func TestToStatusHidesInternalDetails(t *testing.T) {
	st := toStatus(stderrors.New("pq: password authentication failed for user admin"), "svc")
	if strings.Contains(st.Message(), "password") {
		t.Errorf("internal error leaked: %q", st.Message())
	}
	if info := errorInfo(t, st); info == nil || info.GetReason() != "INTERNAL" {
		t.Errorf("ErrorInfo = %v, want reason INTERNAL", info)
	}
}

// TestErrorFromStatusRoundTrip: AppError → status → AppError giữ Kind, Code,
// Message, Metadata (dạng chuỗi) cho cả 7 Kind.
func TestErrorFromStatusRoundTrip(t *testing.T) {
	for kind := range codeByKind {
		in := apperrors.New(kind, "SOME_CODE", "msg").WithMetadata("k", "v")
		out := ErrorFromStatus(toStatus(in, "svc").Err())
		if out.Kind != kind || out.Code != "SOME_CODE" || out.Message != "msg" || out.Metadata["k"] != "v" {
			t.Errorf("round trip of %s = %+v", kind, out)
		}
		if !stderrors.Is(out, &apperrors.AppError{Kind: kind, Code: "SOME_CODE"}) {
			t.Errorf("errors.Is by Kind/Code failed for %s", kind)
		}
	}
}

func TestErrorFromStatusWithoutErrorInfo(t *testing.T) {
	cases := []struct {
		err      error
		wantKind apperrors.Kind
		wantCode string
	}{
		{status.Error(codes.NotFound, "nope"), apperrors.KindNotFound, "NOT_FOUND"},
		{status.Error(codes.AlreadyExists, "dup"), apperrors.KindConflict, "ALREADY_EXISTS"},
		{status.Error(codes.DeadlineExceeded, "slow"), apperrors.KindUnavailable, "DEADLINE_EXCEEDED"},
		{status.Error(codes.Unimplemented, "x"), apperrors.KindInternal, "UNIMPLEMENTED"},
		{stderrors.New("not a status"), apperrors.KindInternal, "UNKNOWN"},
	}
	for _, tc := range cases {
		ae := ErrorFromStatus(tc.err)
		if ae.Kind != tc.wantKind || ae.Code != tc.wantCode {
			t.Errorf("ErrorFromStatus(%v) = kind %s code %s; want %s %s", tc.err, ae.Kind, ae.Code, tc.wantKind, tc.wantCode)
		}
		if !stderrors.Is(ae, tc.err) {
			t.Errorf("Cause should keep the original error %v", tc.err)
		}
	}
	if ErrorFromStatus(nil) != nil {
		t.Error("ErrorFromStatus(nil) should be nil")
	}
}

func TestUpperSnake(t *testing.T) {
	for in, want := range map[string]string{
		"OK": "OK", "InvalidArgument": "INVALID_ARGUMENT", "DeadlineExceeded": "DEADLINE_EXCEEDED", "Unknown": "UNKNOWN",
	} {
		if got := upperSnake(in); got != want {
			t.Errorf("upperSnake(%q) = %q, want %q", in, got, want)
		}
	}
}
