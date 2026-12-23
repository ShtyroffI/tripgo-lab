package server_test

import (
	"context"
	"log/slog"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	tripv1 "github.com/ShtyroffI/tripgo-lab/internal/generated/trip/v1"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/interceptor"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/server"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/telemetry"
)

type env struct {
	client  tripv1.TripServiceClient
	conn    *grpc.ClientConn
	srv     *server.Server
	create  *MockcreateHandler
	spans   *tracetest.SpanRecorder
	metrics *sdkmetric.ManualReader
	served  chan error // получает результат Serve один раз, затем закрывается
}

// newEnv поднимает настоящий gRPC-сервер с боевой цепочкой перехватчиков на
// bufconn. Ручки: моки
func newEnv(t *testing.T) *env {
	t.Helper()
	ctrl := gomock.NewController(t)

	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	log := telemetry.NewLogger(discard{}, slog.LevelDebug, "trip-service")

	metricsIC, err := interceptor.Metrics(mp)
	require.NoError(t, err)

	create := NewMockcreateHandler(ctrl)
	srv := server.New("bufnet", server.Handlers{
		Create:        create,
		Get:           NewMockgetHandler(ctrl),
		Finish:        NewMockfinishHandler(ctrl),
		AddPosition:   NewMockaddPositionHandler(ctrl),
		ListPositions: NewMocklistPositionsHandler(ctrl),
	},
		interceptor.Tracing(tp, propagation.TraceContext{}),
		grpc.ChainUnaryInterceptor(interceptor.Recover(log), interceptor.Logging(log), metricsIC),
	)

	lis := bufconn.Listen(1 << 20)
	served := make(chan error, 1)
	go func() {
		served <- srv.Serve(lis)
		close(served)
	}()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	e := &env{
		client: tripv1.NewTripServiceClient(conn), conn: conn, srv: srv,
		create: create, spans: spans, metrics: reader, served: served,
	}
	t.Cleanup(func() {
		_ = conn.Close()
		// Повторный Shutdown безопасен: сервер уже остановлен
		_ = srv.Shutdown(context.Background())
		// Если тест уже прочитал результат, канал закрыт и отдаст nil
		assert.NoError(t, <-served)
	})
	return e
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

func TestCreateTripOK(t *testing.T) {
	e := newEnv(t)
	e.create.EXPECT().CreateTrip(gomock.Any(), gomock.Any()).
		Return(&tripv1.Trip{Id: "trip-1"}, nil)

	got, err := e.client.CreateTrip(context.Background(), &tripv1.CreateTripRequest{})

	require.NoError(t, err)
	assert.Equal(t, "trip-1", got.GetId())

	// Спан: имя "{service}/{method}" без значений из запроса
	ended := e.spans.Ended()
	require.Len(t, ended, 1)
	assert.Equal(t, "tripgo.trip.v1.TripService/CreateTrip", ended[0].Name())
	assert.Equal(t, codes.Unset, ended[0].Status().Code)
}

func TestErrorCodePassesThroughAndIsMeasured(t *testing.T) {
	e := newEnv(t)
	e.create.EXPECT().CreateTrip(gomock.Any(), gomock.Any()).
		Return(nil, status.Error(grpccodes.AlreadyExists, "driver already has an active trip"))

	_, err := e.client.CreateTrip(context.Background(), &tripv1.CreateTripRequest{})

	assert.Equal(t, grpccodes.AlreadyExists, status.Code(err))

	var rm metricdata.ResourceMetrics
	require.NoError(t, e.metrics.Collect(context.Background(), &rm))
	var found bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "rpc.server.duration" {
				continue
			}
			hist, ok := m.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			require.Len(t, hist.DataPoints, 1)
			code, _ := hist.DataPoints[0].Attributes.Value("rpc.grpc.status_code")
			assert.Equal(t, int64(grpccodes.AlreadyExists), code.AsInt64())
			found = true
		}
	}
	// Метрику пишет только наш перехватчик: otelgrpc свои выключены
	assert.True(t, found)
}

func TestPanicBecomesInternalAndServerSurvives(t *testing.T) {
	e := newEnv(t)
	e.create.EXPECT().CreateTrip(gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *tripv1.CreateTripRequest) (*tripv1.Trip, error) { panic("boom") })

	_, err := e.client.CreateTrip(context.Background(), &tripv1.CreateTripRequest{})

	require.Equal(t, grpccodes.Internal, status.Code(err))
	assert.NotContains(t, err.Error(), "boom")

	ended := e.spans.Ended()
	require.Len(t, ended, 1)
	assert.Equal(t, codes.Error, ended[0].Status().Code)

	// Сервер жив и отвечает дальше
	resp, err := healthpb.NewHealthClient(e.conn).Check(context.Background(), &healthpb.HealthCheckRequest{})
	require.NoError(t, err)
	assert.Equal(t, healthpb.HealthCheckResponse_SERVING, resp.GetStatus())
}

func TestHealthServing(t *testing.T) {
	e := newEnv(t)
	hc := healthpb.NewHealthClient(e.conn)

	for _, name := range []string{"", tripv1.TripService_ServiceDesc.ServiceName} {
		resp, err := hc.Check(context.Background(), &healthpb.HealthCheckRequest{Service: name})
		require.NoError(t, err, name)
		assert.Equal(t, healthpb.HealthCheckResponse_SERVING, resp.GetStatus(), name)
	}
}

func TestReflectionListsServices(t *testing.T) {
	e := newEnv(t)
	stream, err := reflectionpb.NewServerReflectionClient(e.conn).ServerReflectionInfo(context.Background())
	require.NoError(t, err)
	require.NoError(t, stream.Send(&reflectionpb.ServerReflectionRequest{
		MessageRequest: &reflectionpb.ServerReflectionRequest_ListServices{ListServices: ""},
	}))

	resp, err := stream.Recv()
	require.NoError(t, err)

	services := resp.GetListServicesResponse().GetService()
	names := make([]string, 0, len(services))
	for _, s := range services {
		names = append(names, s.GetName())
	}
	assert.Contains(t, names, "tripgo.trip.v1.TripService")
	assert.Contains(t, names, "grpc.health.v1.Health")
}

func TestShutdownIsGraceful(t *testing.T) {
	e := newEnv(t)
	hc := healthpb.NewHealthClient(e.conn)

	require.NoError(t, e.srv.Shutdown(context.Background()))
	// Serve вернулся без ошибки: остановка штатная
	require.NoError(t, <-e.served)

	// Новые вызовы после остановки не проходят
	_, err := hc.Check(context.Background(), &healthpb.HealthCheckRequest{})
	assert.Equal(t, grpccodes.Unavailable, status.Code(err))
}

func TestShutdownForcesStopWhenContextExpires(t *testing.T) {
	e := newEnv(t)
	started := make(chan struct{})
	e.create.EXPECT().CreateTrip(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
			close(started)
			<-ctx.Done() // вызов висит, пока сервер не оборвёт его через Stop
			return nil, ctx.Err()
		})

	callDone := make(chan error, 1)
	go func() {
		_, err := e.client.CreateTrip(context.Background(), &tripv1.CreateTripRequest{})
		callDone <- err
	}()
	<-started

	// Бюджет уже исчерпан: GracefulStop не дождётся, вызывается Stop
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := e.srv.Shutdown(ctx)

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, grpccodes.Unavailable, status.Code(<-callDone))
}
