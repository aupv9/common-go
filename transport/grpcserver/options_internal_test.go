package grpcserver

import (
	"io"
	"log/slog"
	"testing"

	"go.uber.org/fx"

	"github.com/aupv9/common-go/config"
	"github.com/aupv9/common-go/health"
)

func TestOptionsFromConfig(t *testing.T) {
	cfg := config.DefaultAppConfig()
	cfg.GRPC.Host = "1.2.3.4"
	cfg.GRPC.Port = 7777
	cfg.GRPC.Reflection = false
	cfg.GRPC.MaxRecvMsgSize = 1024
	cfg.GRPC.MaxSendMsgSize = 2048
	cfg.Otel.Enabled = true
	cfg.GRPC.TLS.Enabled = true
	cfg.GRPC.TLS.CertFile = "c"
	cfg.GRPC.TLS.KeyFile = "k"

	o := defaultOptions()
	for _, opt := range optionsFromConfig(cfg) {
		opt(&o)
	}

	if o.host != "1.2.3.4" || o.port != 7777 {
		t.Errorf("addr = %s:%d", o.host, o.port)
	}
	if o.reflection {
		t.Error("reflection should be off")
	}
	if !o.tracing {
		t.Error("tracing should be on (otel enabled)")
	}
	if o.maxRecvMsgSize != 1024 || o.maxSendMsgSize != 2048 {
		t.Errorf("msg sizes = %d/%d", o.maxRecvMsgSize, o.maxSendMsgSize)
	}
	if !o.tls.Enabled || o.tls.CertFile != "c" {
		t.Errorf("tls = %+v", o.tls)
	}
}

// TestModuleWiresHealthRegistry: Module tự nối health.Registry (nếu app có) và
// đặt ErrorDomain = app.name; không có Registry vẫn chạy.
func TestModuleWiresHealthRegistry(t *testing.T) {
	cfg := config.DefaultAppConfig()
	cfg.App.Name = "orders"
	cfg.GRPC.Port = 0
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := health.NewRegistry("orders", "test")

	for _, withReg := range []bool{true, false} {
		var srv *Server
		opts := []fx.Option{fx.Supply(cfg, log), Module(), fx.Populate(&srv), fx.NopLogger}
		if withReg {
			opts = append(opts, fx.Supply(reg))
		}
		if err := fx.New(opts...).Err(); err != nil {
			t.Fatalf("withReg=%v: %v", withReg, err)
		}
		if (srv.opts.registry != nil) != withReg {
			t.Errorf("withReg=%v: registry wired = %v", withReg, srv.opts.registry != nil)
		}
		if srv.opts.errorDomain != "orders" {
			t.Errorf("errorDomain = %q, want orders", srv.opts.errorDomain)
		}
	}
}
