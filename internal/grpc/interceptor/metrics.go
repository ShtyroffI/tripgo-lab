package interceptor

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const meterName = "github.com/ShtyroffI/tripgo-lab/internal/grpc"

// Границы корзин гистограммы в секундах: те же, что у http.server.request.duration
var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// Metrics пишет rpc.server.duration (секунды) для каждого вызова, включая
// ошибки и панику. Атрибуты: rpc.system, rpc.service, rpc.method (короткое
// имя, например CreateTrip) и rpc.grpc.status_code (число). Значения
// из запроса в атрибуты не попадают, серий не больше, чем методов и кодов
func Metrics(mp metric.MeterProvider) (grpc.UnaryServerInterceptor, error) {
	duration, err := mp.Meter(meterName).Float64Histogram("rpc.server.duration",
		metric.WithDescription("Длительность обработки входящего gRPC-вызова"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(durationBuckets...))
	if err != nil {
		return nil, fmt.Errorf("create rpc.server.duration: %w", err)
	}

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		start := time.Now()
		record := func(code codes.Code) {
			service, method := splitMethod(info.FullMethod)
			duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
				attribute.String("rpc.system", "grpc"),
				attribute.String("rpc.service", service),
				attribute.String("rpc.method", method),
				attribute.Int("rpc.grpc.status_code", int(code)),
			))
		}
		defer func() {
			if p := recover(); p != nil {
				record(codes.Internal)
				panic(p)
			}
			record(status.Code(err))
		}()
		return handler(ctx, req)
	}, nil
}
