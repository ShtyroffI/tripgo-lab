// Package server: gRPC-сервер сервиса поездок. Собирает ручки из
// internal/grpc/trip/* в один tripv1.TripServiceServer, подключает health
// check и reflection и отвечает за запуск и остановку
package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/ShtyroffI/tripgo-lab/internal/generated/trip/v1"
)

// Handlers: ручки, из которых собирается сервис
type Handlers struct {
	Create        createHandler
	Get           getHandler
	Finish        finishHandler
	AddPosition   addPositionHandler
	ListPositions listPositionsHandler
}

// service собирает ручки из разных пакетов в один tripv1.TripServiceServer
// (аналог routes в HTTP). Unimplemented нужен для совместимости вперёд: новый
// метод в proto не сломает сборку, а ответит Unimplemented
type service struct {
	tripv1.UnimplementedTripServiceServer
	h Handlers
}

var _ tripv1.TripServiceServer = service{}

func (s service) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.h.Create.CreateTrip(ctx, req)
}

func (s service) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.h.Get.GetTrip(ctx, req)
}

func (s service) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.h.Finish.FinishTrip(ctx, req)
}

func (s service) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.h.AddPosition.AddPosition(ctx, req)
}

func (s service) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.h.ListPositions.ListPositions(ctx, req)
}

// Server: *grpc.Server вместе с health-сервером и адресом
type Server struct {
	addr   string
	grpc   *grpc.Server
	health *health.Server
}

// serviceNames: имена, для которых health отдаёт статус. "" это общее
// состояние процесса
var serviceNames = []string{"", tripv1.TripService_ServiceDesc.ServiceName}

// New собирает сервер. opts: перехватчики и stats-хендлер, их порядок задаёт
// container (Recover → Tracing → Logging → Metrics). Регистрирует
// TripService, grpc.health.v1.Health и reflection
func New(addr string, h Handlers, opts ...grpc.ServerOption) *Server {
	srv := grpc.NewServer(opts...)
	hs := health.NewServer()

	tripv1.RegisterTripServiceServer(srv, service{h: h})
	healthpb.RegisterHealthServer(srv, hs)
	reflection.Register(srv)

	// До старта сервис не принимает трафик
	for _, name := range serviceNames {
		hs.SetServingStatus(name, healthpb.HealthCheckResponse_NOT_SERVING)
	}

	return &Server{addr: addr, grpc: srv, health: hs}
}

// ListenAndServe слушает адрес из конфигурации и обслуживает соединения,
// пока сервер не остановят. После штатной остановки возвращает nil
func (s *Server) ListenAndServe() error {
	lis, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.addr, err)
	}
	return s.Serve(lis)
}

// Serve обслуживает соединения listener'а (в тестах: bufconn). Отмечает
// сервисы как SERVING и блокируется до остановки
func (s *Server) Serve(lis net.Listener) error {
	for _, name := range serviceNames {
		s.health.SetServingStatus(name, healthpb.HealthCheckResponse_SERVING)
	}
	if err := s.grpc.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

// Shutdown: сначала NOT_SERVING в health (балансировщик перестаёт слать
// трафик), затем GracefulStop: новые соединения не принимаются, текущие
// вызовы дорабатывают. Если ctx кончился раньше, вызовы обрываются через
// Stop и возвращается ошибка
func (s *Server) Shutdown(ctx context.Context) error {
	s.health.Shutdown()

	done := make(chan struct{})
	go func() {
		s.grpc.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.grpc.Stop()
		<-done
		return fmt.Errorf("grpc graceful stop: %w", ctx.Err())
	}
}
