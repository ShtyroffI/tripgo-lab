// Package push: gRPC-клиент Push Service. Реализует интерфейс pushSender
// воркера опроса позиций, поэтому смена транспорта с HTTP на gRPC не затрагивает
// ни usecase, ни воркер
package push

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pushv1 "github.com/ShtyroffI/tripgo-lab/internal/generated/push/v1"
)

const meterName = "github.com/ShtyroffI/tripgo-lab/internal/gateway/push"

// Границы корзин гистограммы в секундах: те же, что у rpc.server.duration
var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// Config задаёт параметры gRPC-клиента Push Service
type Config struct {
	Addr           string
	Timeout        time.Duration
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	Propagator     propagation.TextMapPropagator
	// DialOptions добавляются к опциям соединения (в тестах: dialer для bufconn)
	DialOptions []grpc.DialOption
}

// Error описывает неуспешный ответ Push Service и несёт gRPC-код, чтобы
// Unavailable, DeadlineExceeded и ResourceExhausted различались в логе
type Error struct {
	Code codes.Code
	Msg  string
	err  error
}

// Error возвращает описание ошибки с кодом gRPC
func (e *Error) Error() string {
	if e.Msg == "" {
		return fmt.Sprintf("push service: %s", e.Code)
	}
	return fmt.Sprintf("push service: %s: %s", e.Code, e.Msg)
}

// Unwrap отдаёт исходную ошибку gRPC (в том числе для errors.Is с context.DeadlineExceeded)
func (e *Error) Unwrap() error { return e.err }

// Client выполняет gRPC-вызовы Push Service через одно переиспользуемое соединение
type Client struct {
	conn    *grpc.ClientConn
	client  pushv1.PushServiceClient
	timeout time.Duration
}

// New создаёт клиента: соединение открывается лениво при первом вызове
// и переиспользуется. Собственные метрики otelgrpc отключены, длительность
// пишет перехватчик как rpc.client.duration
func New(cfg Config) (*Client, error) {
	tp := cfg.TracerProvider
	if tp == nil {
		tp = tracenoop.NewTracerProvider()
	}
	mp := cfg.MeterProvider
	if mp == nil {
		mp = metricnoop.NewMeterProvider()
	}
	prop := cfg.Propagator
	if prop == nil {
		prop = propagation.TraceContext{}
	}

	duration, err := mp.Meter(meterName).Float64Histogram("rpc.client.duration",
		metric.WithDescription("Длительность исходящего gRPC-вызова"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(durationBuckets...))
	if err != nil {
		return nil, fmt.Errorf("create rpc.client.duration: %w", err)
	}

	opts := make([]grpc.DialOption, 0, 3+len(cfg.DialOptions))
	opts = append(opts,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler(
			otelgrpc.WithTracerProvider(tp),
			otelgrpc.WithPropagators(prop),
			otelgrpc.WithMeterProvider(metricnoop.NewMeterProvider()),
		)),
		grpc.WithChainUnaryInterceptor(durationInterceptor(duration)),
	)
	opts = append(opts, cfg.DialOptions...)

	conn, err := grpc.NewClient(cfg.Addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("create push grpc client: %w", err)
	}

	return &Client{
		conn:    conn,
		client:  pushv1.NewPushServiceClient(conn),
		timeout: cfg.Timeout,
	}, nil
}

// Close закрывает соединение с Push Service
func (c *Client) Close() error {
	return c.conn.Close()
}

// RequestPosition отправляет команду REQUEST_POSITION водителю для указанной поездки
func (c *Client) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	// Выполняем ровно одну попытку без ретраев: политикой повторов управляет вызывающий слой
	_, err := c.client.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	})
	if err != nil {
		st, _ := status.FromError(err)
		return &Error{Code: st.Code(), Msg: st.Message(), err: err}
	}
	return nil
}

// durationInterceptor пишет rpc.client.duration для каждого вызова, включая ошибки.
// Атрибуты те же, что у rpc.server.duration: значения из запроса в них не попадают
func durationInterceptor(h metric.Float64Histogram) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		start := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)

		service, name := splitMethod(method)
		h.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.service", service),
			attribute.String("rpc.method", name),
			attribute.Int("rpc.grpc.status_code", int(status.Code(err))),
		))
		return err
	}
}

// splitMethod разбирает "/tripgo.push.v1.PushService/SendPush" на сервис и метод
func splitMethod(fullMethod string) (service, method string) {
	name := strings.TrimPrefix(fullMethod, "/")
	if i := strings.LastIndex(name, "/"); i >= 0 {
		return name[:i], name[i+1:]
	}
	return "", name
}
