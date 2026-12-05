package grpcserver_test

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/aupv9/common-go/config"
	apperrors "github.com/aupv9/common-go/errors"
	"github.com/aupv9/common-go/health"
	"github.com/aupv9/common-go/transport/grpcserver"
)

// TestAppErrorCodeReachesClient (qua mạng thật): handler trả AppError → client
// nhận lại đúng Kind, Code, Message, Metadata qua ErrorFromStatus.
func TestAppErrorCodeReachesClient(t *testing.T) {
	conn, _ := startServer(t,
		grpcserver.WithErrorDomain("orders"),
		grpcserver.WithUnaryInterceptor(func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
			return nil, apperrors.NotFound("ORDER_NOT_FOUND", "order not found").WithMetadata("order_id", "o-1")
		}),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	ae := grpcserver.ErrorFromStatus(err)
	if ae.Kind != apperrors.KindNotFound || ae.Code != "ORDER_NOT_FOUND" || ae.Message != "order not found" {
		t.Fatalf("client got %+v", ae)
	}
	if ae.Metadata["order_id"] != "o-1" {
		t.Errorf("metadata = %v", ae.Metadata)
	}
}

func check(t *testing.T, conn *grpc.ClientConn) grpc_health_v1.HealthCheckResponse_ServingStatus {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	return resp.GetStatus()
}

// TestHealthFollowsRegistry: gRPC health của cả server phản ánh readiness của
// health.Registry (checker lỗi → NOT_SERVING) và chuyển NOT_SERVING ngay khi
// drain bắt đầu, kể cả với client đang Watch — trước đây luôn SERVING.
func TestHealthFollowsRegistry(t *testing.T) {
	var dbDown atomic.Bool
	reg := health.NewRegistry("svc", "test")
	reg.Register(health.CheckerFunc{CheckerName: "db", CheckFn: func(context.Context) error {
		if dbDown.Load() {
			return errors.New("connection refused")
		}
		return nil
	}})
	conn, srv := startServer(t, grpcserver.WithHealthRegistry(reg))
	srv.Health().SetServingStatus("orders.v1.Orders", grpc_health_v1.HealthCheckResponse_SERVING)

	if got := check(t, conn); got != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("healthy: status = %v, want SERVING", got)
	}
	dbDown.Store(true)
	if got := check(t, conn); got != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("db down: status = %v, want NOT_SERVING", got)
	}
	dbDown.Store(false)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	watch, err := grpc_health_v1.NewHealthClient(conn).Watch(ctx, &grpc_health_v1.HealthCheckRequest{Service: "orders.v1.Orders"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if resp, err := watch.Recv(); err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("first Watch status = %v, %v", resp.GetStatus(), err)
	}

	if err := reg.Drain(context.Background()); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if resp, err := watch.Recv(); err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("Watch after drain = %v, %v; want NOT_SERVING", resp.GetStatus(), err)
	}
	if got := check(t, conn); got != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Errorf("Check after drain = %v, want NOT_SERVING", got)
	}
}

// TestHealthWithoutRegistryUnchanged: không nối Registry thì health giữ hành vi
// cũ (trạng thái đặt tay qua Health()).
func TestHealthWithoutRegistryUnchanged(t *testing.T) {
	conn, srv := startServer(t)
	if got := check(t, conn); got != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("status = %v, want SERVING", got)
	}
	srv.Health().SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	if got := check(t, conn); got != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Errorf("status = %v, want NOT_SERVING", got)
	}
}

// TestModuleDrainsBeforeStopping (qua fx): khi app dừng, gRPC server vẫn phục vụ
// trong DrainDelay nhưng health trả NOT_SERVING; hết DrainDelay mới dừng.
func TestModuleDrainsBeforeStopping(t *testing.T) {
	const drain = 500 * time.Millisecond
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	_ = lis.Close()

	cfg := config.DefaultAppConfig()
	cfg.GRPC.Host, cfg.GRPC.Port, cfg.GRPC.Reflection = "127.0.0.1", port, false
	reg := health.NewRegistry("svc", "test", health.WithDrainDelay(drain))
	app := fx.New(fx.Supply(cfg, discardLogger(), reg), grpcserver.Module(), fx.NopLogger)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := app.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	conn, err := grpc.NewClient(net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if got := check(t, conn); got != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("before stop: %v", got)
	}

	start := time.Now()
	stopped := make(chan time.Duration, 1)
	go func() {
		_ = app.Stop(ctx)
		stopped <- time.Since(start)
	}()
	select {
	case <-reg.Draining():
	case <-stopped:
		t.Fatal("app stopped without draining first")
	case <-time.After(3 * time.Second):
		t.Fatal("drain never started on stop")
	}
	if got := check(t, conn); got != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Errorf("while draining: %v, want NOT_SERVING (and the RPC must still be served)", got)
	}
	if d := <-stopped; d < drain {
		t.Errorf("stopped after %v, before the %v drain delay", d, drain)
	}
}
