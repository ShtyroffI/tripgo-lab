package interceptor

import (
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
)

// Tracing создаёт серверный спан на входящий вызов и достаёт контекст трейса
// из метаданных (W3C TraceContext). Делаем stats-хендлером otelgrpc, а не
// перехватчиком: он стоит ещё до цепочки перехватчиков, то есть
// «снаружи» всех, и этим удовлетворяет порядок Recover → Tracing → Logging →
// Metrics: Logging и Metrics работают внутри спана, а Recover тоже видит спан
// в ctx. Паника превращается в Internal в Recover и дальше попадает в хендлер
// как обычный возвращённый статус, поэтому спан получает статус Error.
// Имя спана: "tripgo.trip.v1.TripService/CreateTrip", без значений из запроса.
//
// Метрики otelgrpc выключены (как у otelhttp): rpc.server.duration пишет
// Metrics, чтобы не получить две гистограммы с одним именем
func Tracing(tp trace.TracerProvider, propagator propagation.TextMapPropagator) grpc.ServerOption {
	return grpc.StatsHandler(otelgrpc.NewServerHandler(
		otelgrpc.WithTracerProvider(tp),
		otelgrpc.WithPropagators(propagator),
		otelgrpc.WithMeterProvider(noop.NewMeterProvider()),
	))
}
