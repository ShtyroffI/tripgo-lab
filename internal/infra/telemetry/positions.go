package telemetry

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Границы корзин гистограммы длительности запросов координат в секундах
var positionRequestDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// PositionMetrics собирает метрики фонового сканера устаревших координат и пула воркеров
type PositionMetrics struct {
	staleChecks     metric.Int64Counter
	queueSize       metric.Int64Gauge
	activeWorkers   metric.Int64Gauge
	requests        metric.Int64Counter
	requestDuration metric.Float64Histogram
}

// NewPositionMetrics регистрирует метрики сканера устаревших координат и запросов к Push Service
func NewPositionMetrics(mp metric.MeterProvider) (*PositionMetrics, error) {
	meter := mp.Meter(meterName)

	staleChecks, err := meter.Int64Counter("tripgo.stale_checks",
		metric.WithDescription("Результаты проверок устаревших поездок"),
		metric.WithUnit("{check}"))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.stale_checks: %w", err)
	}

	queueSize, err := meter.Int64Gauge("tripgo.position_requests.queue.size",
		metric.WithDescription("Текущее число задач в очереди запросов координат"),
		metric.WithUnit("{request}"))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.position_requests.queue.size: %w", err)
	}

	activeWorkers, err := meter.Int64Gauge("tripgo.position_requests.workers.active",
		metric.WithDescription("Число воркеров, выполняющих запрос координат прямо сейчас"),
		metric.WithUnit("{worker}"))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.position_requests.workers.active: %w", err)
	}

	requests, err := meter.Int64Counter("tripgo.position_requests",
		metric.WithDescription("Запросы координат в Push Service и отброшенные задачи"),
		metric.WithUnit("{request}"))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.position_requests: %w", err)
	}

	requestDuration, err := meter.Float64Histogram("tripgo.position_requests.duration",
		metric.WithDescription("Длительность отправки запроса координат в Push Service"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(positionRequestDurationBuckets...))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.position_requests.duration: %w", err)
	}

	return &PositionMetrics{
		staleChecks:     staleChecks,
		queueSize:       queueSize,
		activeWorkers:   activeWorkers,
		requests:        requests,
		requestDuration: requestDuration,
	}, nil
}

// StaleCheck увеличивает счётчик проверок устаревших поездок с результатом queued, duplicate или dropped
func (m *PositionMetrics) StaleCheck(ctx context.Context, result string) {
	m.staleChecks.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

// PositionRequest увеличивает счётчик запросов координат с результатом success, error или dropped
func (m *PositionMetrics) PositionRequest(ctx context.Context, result string) {
	m.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

// PositionRequestDuration записывает длительность выполнения запроса координат
func (m *PositionMetrics) PositionRequestDuration(ctx context.Context, result string, d time.Duration) {
	m.requestDuration.Record(ctx, d.Seconds(), metric.WithAttributes(attribute.String("result", result)))
}

// QueueSize фиксирует текущий размер очереди запросов координат
func (m *PositionMetrics) QueueSize(ctx context.Context, size int) {
	m.queueSize.Record(ctx, int64(size))
}

// ActiveWorkers фиксирует текущее число активных воркеров
func (m *PositionMetrics) ActiveWorkers(ctx context.Context, active int64) {
	m.activeWorkers.Record(ctx, active)
}
