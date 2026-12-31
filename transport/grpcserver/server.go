package grpcserver

import (
	"context"
	"fmt"
	"log/slog"
	"net"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	grpchealth "google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/aupv9/common-go/health"
)

type Server struct {
	opts   options
	log    *slog.Logger
	grpc   *grpc.Server
	health *grpchealth.Server
}

func New(log *slog.Logger, opts ...Option) (*Server, error) {
	if log == nil {
		return nil, fmt.Errorf("grpcserver: logger is required")
	}
	o := defaultOptions()
	for _, opt := range opts {
		opt(&o)
	}

	unary := []grpc.UnaryServerInterceptor{
		contextUnary(log),
		recoveryUnary(),
		loggingUnary(),
		errorMapUnary(o.errorDomain),
	}
	unary = append(unary, o.extraUnary...)

	stream := []grpc.StreamServerInterceptor{
		contextStream(log),
		recoveryStream(),
		loggingStream(),
		errorMapStream(o.errorDomain),
	}
	stream = append(stream, o.extraStream...)

	serverOpts := []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(unary...),
		grpc.ChainStreamInterceptor(stream...),
	}
	if tlsCfg, err := o.tls.Build(); err != nil {
		return nil, err
	} else if tlsCfg != nil {
		serverOpts = append(serverOpts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}
	if o.tracing {
		serverOpts = append(serverOpts, grpc.StatsHandler(otelgrpc.NewServerHandler()))
	}
	if o.maxRecvMsgSize > 0 {
		serverOpts = append(serverOpts, grpc.MaxRecvMsgSize(o.maxRecvMsgSize))
	}
	if o.maxSendMsgSize > 0 {
		serverOpts = append(serverOpts, grpc.MaxSendMsgSize(o.maxSendMsgSize))
	}
	serverOpts = append(serverOpts, o.serverOpts...)

	gs := grpc.NewServer(serverOpts...)

	hs := grpchealth.NewServer()
	grpc_health_v1.RegisterHealthServer(gs, &healthService{Server: hs, reg: o.registry})
	if o.registry != nil {
		o.registry.OnDrain(hs.Shutdown)
	}

	if o.reflection {
		reflection.Register(gs)
	}

	return &Server{opts: o, log: log, grpc: gs, health: hs}, nil
}

func (s *Server) Server() *grpc.Server { return s.grpc }

func (s *Server) Health() *grpchealth.Server { return s.health }

func (s *Server) Addr() string { return net.JoinHostPort(s.opts.host, fmt.Sprintf("%d", s.opts.port)) }

func (s *Server) Listen() (net.Listener, error) {
	lis, err := net.Listen("tcp", s.Addr())
	if err != nil {
		return nil, fmt.Errorf("grpcserver: listen %s: %w", s.Addr(), err)
	}
	return lis, nil
}

func (s *Server) Serve(lis net.Listener) error {
	s.health.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	s.log.Info("grpc server starting", slog.String("addr", s.Addr()))
	if err := s.grpc.Serve(lis); err != nil {
		return fmt.Errorf("grpcserver: serve: %w", err)
	}
	return nil
}

func (s *Server) Start() error {
	lis, err := s.Listen()
	if err != nil {
		return err
	}
	return s.Serve(lis)
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.log.Info("grpc server stopping")
	s.health.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)

	done := make(chan struct{})
	go func() {
		s.grpc.GracefulStop()
		close(done)
	}()

	stopCtx, cancel := context.WithTimeout(ctx, s.opts.shutdownTimeout)
	defer cancel()
	select {
	case <-done:
		return nil
	case <-stopCtx.Done():
		s.grpc.Stop()
		return stopCtx.Err()
	}
}

type healthService struct {
	*grpchealth.Server
	reg *health.Registry
}

func (h *healthService) Check(ctx context.Context, req *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	resp, err := h.Server.Check(ctx, req)
	if err != nil || h.reg == nil || req.GetService() != "" ||
		resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		return resp, err
	}
	if err := h.reg.Ready(ctx); err != nil {
		return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_NOT_SERVING}, nil //nolint:nilerr
	}
	return resp, nil
}
