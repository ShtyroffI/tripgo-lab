package push_test

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/ShtyroffI/tripgo-lab/internal/gateway/push"
	pushv1 "github.com/ShtyroffI/tripgo-lab/internal/generated/push/v1"
)

// fakePush: фейковый PushService, запоминает запросы и метаданные вызовов
type fakePush struct {
	pushv1.UnimplementedPushServiceServer

	handler func(ctx context.Context) error

	mu       sync.Mutex
	requests []*pushv1.SendPushRequest
	metas    []metadata.MD
}

func (f *fakePush) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.mu.Lock()
	f.requests = append(f.requests, req)
	f.metas = append(f.metas, md)
	f.mu.Unlock()

	if f.handler != nil {
		if err := f.handler(ctx); err != nil {
			return nil, err
		}
	}
	return &pushv1.SendPushResponse{MessageId: "m1"}, nil
}

func (f *fakePush) calls() []*pushv1.SendPushRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*pushv1.SendPushRequest(nil), f.requests...)
}

type env struct {
	client *push.Client
	fake   *fakePush
	reader *sdkmetric.ManualReader
}

func setup(t *testing.T, timeout time.Duration, handler func(ctx context.Context) error, tp *sdktrace.TracerProvider) *env {
	t.Helper()

	lis := bufconn.Listen(1 << 20)
	fake := &fakePush{handler: handler}
	srv := grpc.NewServer()
	pushv1.RegisterPushServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	cfg := push.Config{
		Addr:          "passthrough:///bufnet",
		Timeout:       timeout,
		MeterProvider: mp,
		Propagator:    propagation.TraceContext{},
		DialOptions: []grpc.DialOption{
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
		},
	}
	if tp != nil {
		cfg.TracerProvider = tp
	}

	client, err := push.New(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	return &env{client: client, fake: fake, reader: reader}
}

func TestRequestPosition_Success(t *testing.T) {
	e := setup(t, time.Second, nil, nil)
	tripID, driverID := uuid.New(), uuid.New()

	require.NoError(t, e.client.RequestPosition(context.Background(), tripID, driverID))

	calls := e.fake.calls()
	require.Len(t, calls, 1)
	assert.Equal(t, pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, calls[0].GetKind())
	assert.Equal(t, driverID.String(), calls[0].GetRecipientId())
	assert.Equal(t, map[string]string{"trip_id": tripID.String()}, calls[0].GetData())
	_, err := uuid.Parse(calls[0].GetRequestId())
	assert.NoError(t, err)
}

func TestRequestPosition_ErrorCodes(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.ResourceExhausted, codes.InvalidArgument} {
		t.Run(code.String(), func(t *testing.T) {
			e := setup(t, time.Second, func(context.Context) error {
				return status.Error(code, "boom")
			}, nil)

			err := e.client.RequestPosition(context.Background(), uuid.New(), uuid.New())

			var pe *push.Error
			require.ErrorAs(t, err, &pe)
			assert.Equal(t, code, pe.Code)
			assert.Contains(t, err.Error(), code.String())
			assert.Len(t, e.fake.calls(), 1, "ретраев быть не должно")
		})
	}
}

func TestRequestPosition_Timeout(t *testing.T) {
	e := setup(t, 50*time.Millisecond, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}, nil)

	start := time.Now()
	err := e.client.RequestPosition(context.Background(), uuid.New(), uuid.New())

	var pe *push.Error
	require.ErrorAs(t, err, &pe)
	assert.Equal(t, codes.DeadlineExceeded, pe.Code)
	assert.Less(t, time.Since(start), 2*time.Second)
	assert.Len(t, e.fake.calls(), 1)
}

func TestRequestPosition_TracePropagation(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	e := setup(t, time.Second, nil, tp)

	ctx, span := tp.Tracer("test").Start(context.Background(), "parent")
	require.NoError(t, e.client.RequestPosition(ctx, uuid.New(), uuid.New()))
	span.End()

	e.fake.mu.Lock()
	defer e.fake.mu.Unlock()
	require.Len(t, e.fake.metas, 1)
	tp1 := e.fake.metas[0].Get("traceparent")
	require.Len(t, tp1, 1)
	assert.Contains(t, tp1[0], span.SpanContext().TraceID().String())
}

func TestRequestPosition_DurationMetric(t *testing.T) {
	e := setup(t, time.Second, func(context.Context) error {
		return status.Error(codes.Unavailable, "down")
	}, nil)

	require.Error(t, e.client.RequestPosition(context.Background(), uuid.New(), uuid.New()))

	var rm metricdata.ResourceMetrics
	require.NoError(t, e.reader.Collect(context.Background(), &rm))

	var found *metricdata.Histogram[float64]
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "rpc.client.duration" {
				h, ok := m.Data.(metricdata.Histogram[float64])
				require.True(t, ok)
				found = &h
				assert.Equal(t, "s", m.Unit)
			}
		}
	}
	require.NotNil(t, found, "метрика rpc.client.duration не записана")
	require.Len(t, found.DataPoints, 1)

	dp := found.DataPoints[0]
	assert.Equal(t, uint64(1), dp.Count)
	attrs := dp.Attributes
	for k, want := range map[string]string{
		"rpc.system":  "grpc",
		"rpc.service": "tripgo.push.v1.PushService",
		"rpc.method":  "SendPush",
	} {
		v, ok := attrs.Value(attribute.Key(k))
		require.True(t, ok, k)
		assert.Equal(t, want, v.AsString(), k)
	}
	code, ok := attrs.Value("rpc.grpc.status_code")
	require.True(t, ok)
	assert.Equal(t, int64(codes.Unavailable), code.AsInt64())
}

func TestClient_Close(t *testing.T) {
	e := setup(t, time.Second, nil, nil)

	require.NoError(t, e.client.Close())

	err := e.client.RequestPosition(context.Background(), uuid.New(), uuid.New())
	var pe *push.Error
	require.ErrorAs(t, err, &pe)
	assert.Equal(t, codes.Canceled, pe.Code)
}
